"""인천공항 API 호출 + 누적 pkl 로드 + 가공."""
import calendar
import logging
import os
import requests
import pandas as pd
from datetime import date, datetime, timedelta

logger = logging.getLogger("icn_dashboard.data_loader")

API_URL = "http://apis.data.go.kr/B551177/StatusOfPassengerFlightsDeOdp/getPassengerDeparturesDeOdp"


def fetch_api_day(yyyymmdd, service_key):
    """하루치 API 호출. 실패 시 빈 DataFrame."""
    params = {
        "serviceKey": service_key, "pageNo": "1", "numOfRows": "2000",
        "type": "json", "from_time": "0000", "to_time": "2400", "searchday": yyyymmdd,
    }
    try:
        r = requests.get(API_URL, params=params, timeout=20)
        items = r.json()["response"]["body"]["items"]
        return pd.DataFrame(items) if items else pd.DataFrame()
    except Exception:
        return pd.DataFrame()


def fetch_recent(service_key, days_back=3, days_forward=6):
    """오늘 기준 D-3 ~ D+6 (10일) API 호출 결과 통합."""
    base = date.today() - timedelta(days=days_back)
    days = pd.date_range(base, periods=days_back + 1 + days_forward).strftime("%Y%m%d").tolist()
    dfs = [fetch_api_day(d, service_key) for d in days]
    dfs = [d for d in dfs if len(d) > 0]
    return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()


def load_daily_range(daily_dir, start_ymd: str, end_ymd: str):
    """Daily_Data에서 start_ymd~end_ymd(YYYYMMDD, 포함) 범위 일별 pkl을 로드해 합쳐 반환.

    실제 운항 일자(estimatedDateTime)가 범위 안에 드는 행만 남깁니다.
    """
    if not os.path.isdir(daily_dir):
        return pd.DataFrame()
    start = datetime.strptime(start_ymd, "%Y%m%d")
    end = datetime.strptime(end_ymd, "%Y%m%d")
    if end < start:
        start, end = end, start
    # API는 여러 날짜를 overlap 저장하므로 start-3 ~ end+3 범위 pkl까지 읽어 dedup 후 실제 날짜 필터
    scan_start = start - timedelta(days=3)
    scan_end = end + timedelta(days=3)
    want = set(pd.date_range(scan_start, scan_end).strftime("%Y%m%d"))
    pkls = sorted(
        f for f in os.listdir(daily_dir)
        if f.startswith("flight_schedule_") and f.endswith(".pkl")
        and f[len("flight_schedule_"):-len(".pkl")] in want
    )
    if not pkls:
        return pd.DataFrame()
    dfs = [pd.read_pickle(os.path.join(daily_dir, f)) for f in pkls]
    raw = pd.concat(dfs, ignore_index=True)
    return raw


def load_daily_month(daily_dir, yyyymm):
    """Daily_Data의 해당 월(YYYYMM) 일별 pkl 전체 로드."""
    if not os.path.isdir(daily_dir):
        return pd.DataFrame()
    pkls = sorted(f for f in os.listdir(daily_dir) if f.startswith(f"flight_schedule_{yyyymm}") and f.endswith(".pkl"))
    if not pkls:
        return pd.DataFrame()
    dfs = [pd.read_pickle(os.path.join(daily_dir, f)) for f in pkls]
    return pd.concat(dfs, ignore_index=True)


def load_final_month(final_dir, yyyymm):
    """Final_Data의 해당 월 cum pkl 로드 (이미 가공된 상태)."""
    path = os.path.join(final_dir, f"flight_schedule_{yyyymm}_cum.pkl")
    if os.path.exists(path):
        return pd.read_pickle(path)
    return pd.DataFrame()


def process_raw(raw_df, dest_df):
    """Raw API 데이터 → 집계 가능한 가공 DataFrame (노트북 2셀 로직)."""
    if len(raw_df) == 0:
        return pd.DataFrame()
    df = raw_df.copy()
    df["scheduleDateTime"] = df["scheduleDateTime"].map(lambda x: datetime.strptime(x, "%Y%m%d%H%M"))
    df["estimatedDateTime"] = df["estimatedDateTime"].map(lambda x: datetime.strptime(x, "%Y%m%d%H%M"))
    df["YYYYMMDD"] = df["estimatedDateTime"].map(lambda x: datetime.strptime(x.strftime("%Y-%m-%d"), "%Y-%m-%d"))
    df["YYYY"] = df["estimatedDateTime"].dt.year
    df["MM"] = df["estimatedDateTime"].dt.month
    df["DD"] = df["estimatedDateTime"].dt.day
    df["출발시각"] = df["estimatedDateTime"].dt.hour
    df["출발분"] = df["estimatedDateTime"].dt.minute
    df["Flight_Key"] = df["flightId"] + df["YYYYMMDD"].apply(lambda x: x.strftime("%Y-%m-%d"))
    df["터미널"] = df["terminalid"].apply(lambda x: "T1" if x in ["P01", "P02"] else ("T2" if x == "P03" else x))
    df["목적지"] = (df["airport"] + "(" + df["airportCode"] + ")").str.replace(" ", "")
    df = df.rename(columns={
        "flightId": "운항편명", "airline": "항공사", "chkinrange": "체크인 카운터",
        "gatenumber": "탑승구", "codeshare": "CODESHARE", "masterflightid": "Master_Flight",
    })

    # CODESHARE 정규화: 인천공항 API는 코드셰어가 없는 단독 운항편의 codeshare를
    # 빈값/결측으로 반환하는 경우가 있다(과거 일부 월: 2024.4~7·2025.4~7·9·10 등).
    # 집계(aggregator)는 CODESHARE=="Master"로 운항편을 세므로 빈값이면 통째로 누락돼
    # 2025-10 같은 월이 절반으로 과소집계됐다. 빈값 편은 Master_Flight도 비어 있어
    # (= 슬레이브가 아님) 단독 운항편이 확실하므로 "Master"로 정규화한다. "Slave"만 보존.
    _cs = df["CODESHARE"].astype(str).str.strip()
    df["CODESHARE"] = _cs.where(_cs == "Slave", "Master")

    def _prior(x):
        if x["remark"] == "출발": return 1
        g = x["탑승구"]
        if pd.notna(g) and g != "": return 2
        return 3

    df["priority"] = df.apply(_prior, axis=1)
    # fId가 API 명세상 스케줄별 unique key — Flight_Key(편명+일자)는 자정 넘기는 편의 estimatedDateTime
    # 변경 시 같은 운항이 두 키로 분리될 수 있어 fid 우선. 누락 시에만 Flight_Key fallback.
    if "fid" in df.columns:
        df["_dedup_key"] = df["fid"].where(df["fid"].notna() & (df["fid"] != ""), df["Flight_Key"])
    else:
        df["_dedup_key"] = df["Flight_Key"]
    df = df.sort_values(["_dedup_key", "priority"]).drop_duplicates("_dedup_key", keep="first")

    # 2차 dedup: API가 같은 운항편을 출발 전후로 fid 두 개 발급(EK323 + EK323Y 등) 하는
    # phantom 중복 제거. 자연키 = (estimatedDateTime, 항공사, airportCode, 정규편명).
    # 정규편명은 trailing 'Y' 1회 제거 — 검증 결과 4·5월 Y편 461건 100%가 base편 짝
    # (정규 Y편 0건). MU5012/MU5034 같은 동시각 다른편은 정규편명이 달라 보존됨.
    df["_norm_fid"] = df["운항편명"].where(
        ~(df["운항편명"].astype(str).str.endswith("Y") & (df["운항편명"].astype(str).str.len() > 1)),
        df["운항편명"].astype(str).str[:-1],
    )
    df["_natural_key"] = (
        df["estimatedDateTime"].astype(str) + "|"
        + df["항공사"].astype(str) + "|"
        + df["airportCode"].astype(str) + "|"
        + df["_norm_fid"].astype(str)
    )
    df = df.sort_values(["_natural_key", "priority"]).drop_duplicates("_natural_key", keep="first")
    df = df.drop(columns=["priority", "_dedup_key", "_norm_fid", "_natural_key"])
    return attach_dest(df, dest_df)


def load_dest(path):
    """도착지 매핑 로드. 손으로 고친 파일에 같은 도착지가 여러 줄이면 merge 시
    편수가 배로 늘어나므로 마지막 줄만 사용한다."""
    return pd.read_table(path).drop_duplicates("목적지", keep="last")


def attach_dest(df, dest_df):
    """현재 매핑(국가·지역)을 붙인다. 이미 붙어 있던 매핑 컬럼은 버리고 새로 붙인다."""
    df = df.drop(columns=[c for c in dest_df.columns if c != "목적지" and c in df.columns])
    return pd.merge(df, dest_df, on="목적지", how="left")


def build_current_month(daily_dir, dest_df, service_key, year, month, raw_api=None):
    """이번달 데이터 = Daily_Data 과거 pkl + 최신 API (D-3~D+6) 병합 → 가공."""
    yyyymm = f"{year:04d}{month:02d}"
    raw_daily = load_daily_month(daily_dir, yyyymm)
    if raw_api is None:
        raw_api = fetch_recent(service_key)
    raw = pd.concat([raw_daily, raw_api], ignore_index=True) if len(raw_daily) and len(raw_api) else (raw_daily if len(raw_daily) else raw_api)
    if len(raw) == 0:
        return pd.DataFrame()
    df = process_raw(raw, dest_df)
    df = df[(df["YYYY"] == year) & (df["MM"] == month)]
    df = df.drop_duplicates("Flight_Key")
    return df


def build_previous_month(final_dir, daily_dir, dest_df, year, month, *, raw_api, today=None):
    """지난달 데이터 = Final_Data cum pkl 우선, 없으면 Daily_Data + API(prev월 분만) 재가공.

    raw_api: 호출자가 명시적으로 전달해야 하는 keyword-only. 진행중인 월이 prev로
    분류되거나(말일 미리보기) 백필 누락이 있을 때 raw_api로 보강 — None을 명시 전달
    하면 보강 없이 Daily만 사용.

    today: cum pkl을 신뢰할지 판단용. (year, month)가 today의 월 이상이면 진행중·미래월
    이라 cum pkl이 부분 데이터일 수 있어 무시하고 Daily+API로 재구성한다.
    """
    yyyymm = f"{year:04d}{month:02d}"
    if today is None:
        today = date.today()
    is_completed_month = (year, month) < (today.year, today.month)
    if is_completed_month:
        cum = load_final_month(final_dir, yyyymm)
        if len(cum) > 0:
            df = cum.drop_duplicates("Flight_Key")
            df = df[(df["YYYY"] == year) & (df["MM"] == month)]
            # 부분 cum pkl 감지: 그 달의 말일보다 max DD가 작으면 신뢰하지 않고 폴백
            last_dom = calendar.monthrange(year, month)[1]
            if "DD" in df.columns and len(df) > 0:
                cum_max_dd = int(df["DD"].max())
                if cum_max_dd >= last_dom:
                    # cum pkl의 국가·지역은 생성 시점 매핑으로 굳어 있다 → 현재 매핑으로 다시 붙인다
                    # (신규 도착지를 추가해도 지난달이 미매핑으로 남던 문제, 2026-11-29)
                    return attach_dest(df, dest_df)
                logger.info(
                    "partial cum pkl for %s detected (max DD=%d < last_dom=%d) — "
                    "falling back to Daily+API",
                    yyyymm, cum_max_dd, last_dom,
                )
    raw_daily = load_daily_month(daily_dir, yyyymm)
    parts = [d for d in [raw_daily, raw_api] if d is not None and len(d) > 0]
    if not parts:
        return pd.DataFrame()
    raw = parts[0] if len(parts) == 1 else pd.concat(parts, ignore_index=True)
    df = process_raw(raw, dest_df).drop_duplicates("Flight_Key")
    return df[(df["YYYY"] == year) & (df["MM"] == month)]
