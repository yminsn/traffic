import os
import sys
import time
import math
import hashlib
import json
import logging
import traceback
from typing import Dict, List, Any, Optional, Tuple
import requests
from dotenv import load_dotenv
from flask import Flask, render_template_string, jsonify, request, redirect
import folium

# Windows 콘솔 cp949 인코딩 에러 방지
if sys.platform == "win32":
    try:
        if hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        if hasattr(sys.stderr, "reconfigure"):
            sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

# --------------------------------------------------------------------------
# 1. 로깅 및 환경 변수 로드
# --------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger("TrafficSignalMVP")

load_dotenv()

SEOUL_TRAFFIC_API_KEY = os.getenv("SEOUL_TRAFFIC_API_KEY", "").strip()

# 200 OK 나오는 원본 공식 주소
API_URL_1_REMAIN = os.getenv(
    "API_URL_1_REMAIN",
    "http://t-data.seoul.go.kr/apig/apiman-gateway/tapi/v2xSignalPhaseTimingInformation/1.0"
).strip()
API_URL_2_SCHEDULE = os.getenv(
    "API_URL_2_SCHEDULE",
    "http://t-data.seoul.go.kr/apig/apiman-gateway/tapi/v2xSignalPhaseInformation/1.0"
).strip()

app = Flask(__name__)

# --------------------------------------------------------------------------
# 2. 좌표 유효성 검증 및 경도/위도(lat/lng) 반전 자동 교정 함수
# --------------------------------------------------------------------------
def validate_and_fix_lat_lng(lat: Any, lng: Any) -> Tuple[float, float]:
    """
    대한민국 위경도 유효 범위 검증 및 반전 자동 교정:
    - 위도(Latitude): 약 33.0 ~ 39.0 (서울 기준 약 37.49)
    - 경도(Longitude): 약 124.0 ~ 132.0 (서울 기준 약 126.95)
    - 만약 [lng, lat] 순서로 입력되었거나 반전된 경우 [lat, lng]로 안전하게 교정합니다.
    """
    try:
        lat_f = float(lat)
        lng_f = float(lng)

        # 위도 자리에 경도(124~132), 경도 자리에 위도(33~39)가 온 경우 교정
        if (124.0 <= lat_f <= 132.0) and (33.0 <= lng_f <= 39.0):
            return lng_f, lat_f

        # 정상 위경도
        if (33.0 <= lat_f <= 39.0) and (124.0 <= lng_f <= 132.0):
            return lat_f, lng_f

        # 범위를 벗어나더라도 첫 인자가 더 크면 교정 시도
        if lat_f > 100.0 and lng_f < 50.0:
            return lng_f, lat_f

        return lat_f, lng_f
    except (ValueError, TypeError):
        return 37.4963, 126.9568


# --------------------------------------------------------------------------
# 3. T-Data 신호 상태 및 잔여시간 정밀 파싱 함수 (오직 원본 연산만 적용)
# --------------------------------------------------------------------------
def parse_signal_state(stat_nm: Any) -> str:
    """
    T-Data V2X 실시간 보행신호 상태 판정:
    - 'protected-Movement-Allowed' 또는 'permissive-Movement-Allowed' (또는 'GREEN', 'WALK') -> 'GREEN'
    - 'stop-And-Remain' (또는 None / 'RED') -> 'RED'
    """
    if not stat_nm:
        return "RED"
    raw = str(stat_nm).strip().lower()
    if any(keyword in raw for keyword in [
        "allowed",
        "green",
        "walk",
        "protected-movement-allowed",
        "permissive-movement-allowed"
    ]):
        return "GREEN"
    return "RED"


def parse_remaining_seconds(rmdr_cs: Any) -> int:
    """
    T-Data 1/10초 단위(centisecond) 잔여시간 -> 정수 초(seconds) 변환:
    - 오직 int(round(float(rmdr_cs) / 10.0)) 연산만 적용
    """
    if rmdr_cs is None:
        return 0
    try:
        val = float(rmdr_cs)
        if val <= 0:
            return 0
        return int(round(val / 10.0))
    except (ValueError, TypeError):
        return 0


# --------------------------------------------------------------------------
# 4. 백엔드 메모리 캐싱 (성공 300초 / Fallback 12초 TTL 분리 & 429 방지)
# --------------------------------------------------------------------------
class RateLimitException(Exception):
    """HTTP 429 Too Many Requests 예외"""
    pass


class SignalDataMemoryCache:
    """
    T-Data V2X API의 5분 재호출 제한(V2X_REPEAT_CALL_LIMIT, 429)을 방어하는 메모리 캐시.
    - 실시간 API 성공 시 TTL: 300초 (5분)
    - Fallback 시 TTL: 12초
    - 가상 주기 생성 없이 경과 시간(elapsed)만 정직하게 차감
    """
    def __init__(self, normal_ttl: float = 300.0, fallback_ttl: float = 12.0):
        self.normal_ttl = normal_ttl
        self.fallback_ttl = fallback_ttl
        self.current_ttl = normal_ttl
        self.cached_signals: List[Dict[str, Any]] = []
        self.cached_timestamp: float = 0.0
        self.is_fallback: bool = False

    def is_valid(self) -> bool:
        return (
            bool(self.cached_signals)
            and (time.time() - self.cached_timestamp) < self.current_ttl
        )

    def remaining_ttl(self) -> int:
        rem = self.current_ttl - (time.time() - self.cached_timestamp)
        return max(0, int(rem))

    def clear(self):
        """캐시 강제 초기화"""
        self.cached_signals = []
        self.cached_timestamp = 0.0
        self.is_fallback = False

    def get(self) -> Optional[List[Dict[str, Any]]]:
        if not self.cached_signals:
            return None

        elapsed = int(time.time() - self.cached_timestamp)
        adjusted = []
        for s in self.cached_signals:
            item = dict(s)
            orig_remain = item.get("remaining_seconds", 0)
            item["remaining_seconds"] = max(0, orig_remain - elapsed)
            item["from_cache"] = True
            adjusted.append(item)

        return adjusted

    def set(self, signals: List[Dict[str, Any]], is_fallback: bool = False):
        self.cached_signals = signals
        self.cached_timestamp = time.time()
        self.is_fallback = is_fallback
        self.current_ttl = self.fallback_ttl if is_fallback else self.normal_ttl


# 캐시 인스턴스 (정상 300초, Fallback 12초)
signal_cache = SignalDataMemoryCache(normal_ttl=300.0, fallback_ttl=12.0)

# --------------------------------------------------------------------------
# 5. 숭실대 지정 7개 보행신호등 정밀 위경도(WGS84) & T-Data(2691) API 매핑
# --------------------------------------------------------------------------
INTERSECTION_CENTER = (37.4954, 126.9572)

SOONGSIL_PEDESTRIAN_SIGNALS: List[Dict[str, Any]] = [
    {
        "id": "signal_01",
        "name": "숭실대입구역 2-3번 출구 횡단보도 (동측)",
        "lat": 37.4959,
        "lng": 126.954,
        "itstId": "2691",
        "field": "etPdsg",
    },
    {
        "id": "signal_02",
        "name": "숭실대입구역 3(정문)-4번 출구 횡단보도 (서측)",
        "lat": 37.49564,
        "lng": 126.95468,
        "itstId": "2691",
        "field": "wtPdsg",
    },
    {
        "id": "signal_03",
        "name": "숭실대 중문 아래쪽 횡단보도 1",
        "lat": 37.49543,
        "lng": 126.9564,
        "itstId": "2691",
        "field": "stPdsg",
    },
    {
        "id": "signal_04",
        "name": "숭실대 중문 위쪽 횡단보도 2",
        "lat": 37.49532,
        "lng": 126.957,
        "itstId": "2691",
        "field": "copy_03",
    },
    {
        "id": "signal_05",
        "name": "숭실대 농구장 앞 횡단보도 A",
        "lat": 37.495,
        "lng": 126.95932,
        "itstId": "2691",
        "field": "ntPdsg",
    },
    {
        "id": "signal_06",
        "name": "숭실대 농구장 앞 횡단보도 B",
        "lat": 37.4951,
        "lng": 126.95855,
        "itstId": "2691",
        "field": "copy_05",
    },
    {
        "id": "signal_07",
        "name": "숭실대 레지던스홀(기숙사) 앞 횡단보도",
        "lat": 37.49487,
        "lng": 126.9603,
        "itstId": "2691",
        "field": "swPdsg_or_stPdsg",
    },
]


# --------------------------------------------------------------------------
# 6. API 호출 함수 (429 감지 및 HTTP 상태코드 로깅)
# --------------------------------------------------------------------------
def fetch_api_data(api_label: str, url: str, api_key: str) -> List[Dict[str, Any]]:
    """T-Data API 호출"""
    key_masked = f"{api_key[:4]}****{api_key[-4:]}" if len(api_key) >= 8 else "미설정"
    print("\n" + "=" * 60)
    print(f"[API 요청] {api_label}")
    print(f"[요청 URL] {url}")
    print(f"[API KEY] {key_masked} (길이: {len(api_key)}자)")
    print("=" * 60)

    if not api_key:
        error_msg = f"[{api_label}] .env에 SEOUL_TRAFFIC_API_KEY가 비어있습니다."
        logger.error(error_msg)
        raise ValueError(error_msg)

    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"}
    params = {"apikey": api_key}

    try:
        response = requests.get(url, params=params, headers=headers, timeout=6)
        print(f"[응답 상태코드] HTTP {response.status_code} {response.reason}")

        if response.status_code == 429:
            error_body = response.text[:400].strip()
            print(f"[HTTP 429 감지 (5분 제한)]: {error_body}")
            logger.warning(f"[{api_label}] 429 Rate Limit (V2X_REPEAT_CALL_LIMIT): 단기 Fallback 캐시(12초)를 활성화합니다.")
            raise RateLimitException("V2X_REPEAT_CALL_LIMIT: 429 Too Many Requests")

        if response.status_code >= 400:
            error_body = response.text[:400].strip()
            logger.error(f"[{api_label}] HTTP {response.status_code} 에러: {error_body}")
            response.raise_for_status()

        try:
            payload = response.json()
        except Exception as json_err:
            logger.error(f"[{api_label}] JSON 파싱 오류: {json_err}")
            raise

        items: List[Dict[str, Any]] = []
        if isinstance(payload, list):
            items = payload
        elif isinstance(payload, dict):
            if "body" in payload and isinstance(payload["body"], dict):
                items = payload["body"].get("items") or []
            elif "data" in payload and isinstance(payload["data"], list):
                items = payload["data"]
            elif "items" in payload and isinstance(payload["items"], list):
                items = payload["items"]
            elif "row" in payload and isinstance(payload["row"], list):
                items = payload["row"]
            else:
                for k, v in payload.items():
                    if isinstance(v, list):
                        items = v
                        break

        print(f"[API 응답 성공] {api_label}: 수신 데이터 {len(items)}건")
        return items

    except requests.exceptions.RequestException as req_err:
        logger.error(f"[{api_label}] 통신 실패: {req_err}")
        raise


# --------------------------------------------------------------------------
# 7. 숭실대 지정 7개 보행신호등 Fallback 모의 데이터 생성
# --------------------------------------------------------------------------
def generate_fallback_mock_data() -> List[Dict[str, Any]]:
    """API 호출 실패 시 단기 Fallback 데이터 (임의 오프셋 계산 완전 배제)"""
    now_str = time.strftime("%H:%M:%S")
    return [
        {
            "id": "signal_01",
            "name": "숭실대입구역 2-3번 출구 횡단보도 (동측)",
            "lat": 37.4959,
            "lng": 126.954,
            "itstId": "2691",
            "field": "etPdsg",
            "state": "GREEN",
            "remaining_seconds": 25,
            "display_title": "현재 초록불 남은 시간",
            "is_mock": True,
            "last_updated": now_str
        },
        {
            "id": "signal_02",
            "name": "숭실대입구역 3(정문)-4번 출구 횡단보도 (서측)",
            "lat": 37.49564,
            "lng": 126.95468,
            "itstId": "2691",
            "field": "wtPdsg",
            "state": "GREEN",
            "remaining_seconds": 25,
            "display_title": "현재 초록불 남은 시간",
            "is_mock": True,
            "last_updated": now_str
        },
        {
            "id": "signal_03",
            "name": "숭실대 중문 아래쪽 횡단보도 1",
            "lat": 37.49543,
            "lng": 126.9564,
            "itstId": "2691",
            "field": "stPdsg",
            "state": "RED",
            "remaining_seconds": 40,
            "display_title": "다음 초록불까지 대기 시간",
            "is_mock": True,
            "last_updated": now_str
        },
        {
            "id": "signal_04",
            "name": "숭실대 중문 위쪽 횡단보도 2",
            "lat": 37.49532,
            "lng": 126.957,
            "itstId": "2691",
            "field": "copy_03",
            "state": "RED",
            "remaining_seconds": 40,
            "display_title": "다음 초록불까지 대기 시간",
            "is_mock": True,
            "last_updated": now_str
        },
        {
            "id": "signal_05",
            "name": "숭실대 농구장 앞 횡단보도 A",
            "lat": 37.495,
            "lng": 126.95932,
            "itstId": "2691",
            "field": "ntPdsg",
            "state": "RED",
            "remaining_seconds": 30,
            "display_title": "다음 초록불까지 대기 시간",
            "is_mock": True,
            "last_updated": now_str
        },
        {
            "id": "signal_06",
            "name": "숭실대 농구장 앞 횡단보도 B",
            "lat": 37.4951,
            "lng": 126.95855,
            "itstId": "2691",
            "field": "copy_05",
            "state": "RED",
            "remaining_seconds": 30,
            "display_title": "다음 초록불까지 대기 시간",
            "is_mock": True,
            "last_updated": now_str
        },
        {
            "id": "signal_07",
            "name": "숭실대 레지던스홀(기숙사) 앞 횡단보도",
            "lat": 37.49487,
            "lng": 126.9603,
            "itstId": "2691",
            "field": "stPdsg",
            "state": "RED",
            "remaining_seconds": 40,
            "display_title": "다음 초록불까지 대기 시간",
            "is_mock": True,
            "last_updated": now_str
        },
    ]


# --------------------------------------------------------------------------
# 8. T-Data 신호 매핑 및 지정 7개 보행신호등 결합 (2691 방위별 원본 1:1 바인딩)
# --------------------------------------------------------------------------
def get_merged_signal_data() -> List[Dict[str, Any]]:
    """
    T-Data API (itstId: 2691) 방위별 보행신호 필드 1:1 직접 바인딩
    - 1. signal_01: 2691 etPdsgStatNm / etPdsgRmdrCs (동측)
    - 2. signal_02: 2691 wtPdsgStatNm / wtPdsgRmdrCs (서측)
    - 3. signal_03: 2691 stPdsgStatNm / stPdsgRmdrCs (남측)
    - 4. signal_04: signal_03 (stPdsg) 100% 원본 참조
    - 5. signal_05: 2691 ntPdsgStatNm / ntPdsgRmdrCs (북측)
    - 6. signal_06: signal_05 (ntPdsg) 100% 원본 참조
    - 7. signal_07: 2691 swPdsg/nwPdsg 보조 필드 또는 stPdsg 원본 실시간 값 매핑
    """
    if signal_cache.is_valid():
        cached_result = signal_cache.get()
        if cached_result and len(cached_result) == len(SOONGSIL_PEDESTRIAN_SIGNALS):
            return cached_result

    try:
        raw_timing_list = fetch_api_data("API 1 (잔여시간)", API_URL_1_REMAIN, SEOUL_TRAFFIC_API_KEY)
        raw_phase_list = fetch_api_data("API 2 (신호정보)", API_URL_2_SCHEDULE, SEOUL_TRAFFIC_API_KEY)

        # itstId "2691" 교차로 데이터 탐색
        phase_2691: Dict[str, Any] = {}
        for p in raw_phase_list:
            if str(p.get("itstId", "")).strip() == "2691" or str(p.get("signalId", "")).strip() == "2691":
                phase_2691 = p
                break
        if not phase_2691 and raw_phase_list:
            for p in raw_phase_list:
                if "etPdsgStatNm" in p or "stPdsgStatNm" in p or "ntPdsgStatNm" in p:
                    phase_2691 = p
                    break

        timing_2691: Dict[str, Any] = {}
        for t in raw_timing_list:
            if str(t.get("itstId", "")).strip() == "2691" or str(t.get("signalId", "")).strip() == "2691":
                timing_2691 = t
                break
        if not timing_2691 and raw_timing_list:
            for t in raw_timing_list:
                if "etPdsgRmdrCs" in t or "stPdsgRmdrCs" in t or "ntPdsgRmdrCs" in t:
                    timing_2691 = t
                    break

        if not phase_2691 and not timing_2691:
            logger.warning("[API 2691] 2691 교차로 수신 데이터가 없어 Fallback 데이터로 전환합니다.")
            fb_data = generate_fallback_mock_data()
            signal_cache.set(fb_data, is_fallback=True)
            return fb_data

        now_str = time.strftime("%H:%M:%S")

        # 1. [signal_01] 숭실대입구역 2-3번 출구 (동측): etPdsg
        et_stat_raw = phase_2691.get("etPdsgStatNm")
        et_rmdr_raw = timing_2691.get("etPdsgRmdrCs")
        s1_state = parse_signal_state(et_stat_raw)
        s1_remain = parse_remaining_seconds(et_rmdr_raw)
        s1_title = "현재 초록불 남은 시간" if s1_state == "GREEN" else "다음 초록불까지 대기 시간"

        sig1 = {
            "id": "signal_01",
            "name": "숭실대입구역 2-3번 출구 횡단보도 (동측)",
            "lat": 37.4959,
            "lng": 126.954,
            "itstId": "2691",
            "field": "etPdsg",
            "state": s1_state,
            "remaining_seconds": s1_remain,
            "display_title": s1_title,
            "is_mock": False,
            "last_updated": now_str
        }

        # 2. [signal_02] 숭실대입구역 3-4번 출구 (서측): wtPdsg
        wt_stat_raw = phase_2691.get("wtPdsgStatNm")
        wt_rmdr_raw = timing_2691.get("wtPdsgRmdrCs")
        s2_state = parse_signal_state(wt_stat_raw)
        s2_remain = parse_remaining_seconds(wt_rmdr_raw)
        s2_title = "현재 초록불 남은 시간" if s2_state == "GREEN" else "다음 초록불까지 대기 시간"

        sig2 = {
            "id": "signal_02",
            "name": "숭실대입구역 3(정문)-4번 출구 횡단보도 (서측)",
            "lat": 37.49564,
            "lng": 126.95468,
            "itstId": "2691",
            "field": "wtPdsg",
            "state": s2_state,
            "remaining_seconds": s2_remain,
            "display_title": s2_title,
            "is_mock": False,
            "last_updated": now_str
        }

        # 3. [signal_03] 숭실대 중문 아래쪽 횡단보도 1 (남측): stPdsg
        st_stat_raw = phase_2691.get("stPdsgStatNm")
        st_rmdr_raw = timing_2691.get("stPdsgRmdrCs")
        s3_state = parse_signal_state(st_stat_raw)
        s3_remain = parse_remaining_seconds(st_rmdr_raw)
        s3_title = "현재 초록불 남은 시간" if s3_state == "GREEN" else "다음 초록불까지 대기 시간"

        sig3 = {
            "id": "signal_03",
            "name": "숭실대 중문 아래쪽 횡단보도 1",
            "lat": 37.49543,
            "lng": 126.9564,
            "itstId": "2691",
            "field": "stPdsg",
            "state": s3_state,
            "remaining_seconds": s3_remain,
            "display_title": s3_title,
            "is_mock": False,
            "last_updated": now_str
        }

        # 4. [signal_04] 숭실대 중문 위쪽 횡단보도 2 (signal_03 100% 원본 참조)
        sig4 = {
            "id": "signal_04",
            "name": "숭실대 중문 위쪽 횡단보도 2",
            "lat": 37.49532,
            "lng": 126.957,
            "itstId": "2691",
            "field": "copy_03",
            "state": s3_state,
            "remaining_seconds": s3_remain,
            "display_title": s3_title,
            "is_mock": False,
            "last_updated": now_str
        }

        # 5. [signal_05] 숭실대 농구장 앞 횡단보도 A (북측): ntPdsg
        nt_stat_raw = phase_2691.get("ntPdsgStatNm")
        nt_rmdr_raw = timing_2691.get("ntPdsgRmdrCs")
        s5_state = parse_signal_state(nt_stat_raw)
        s5_remain = parse_remaining_seconds(nt_rmdr_raw)
        s5_title = "현재 초록불 남은 시간" if s5_state == "GREEN" else "다음 초록불까지 대기 시간"

        sig5 = {
            "id": "signal_05",
            "name": "숭실대 농구장 앞 횡단보도 A",
            "lat": 37.495,
            "lng": 126.95932,
            "itstId": "2691",
            "field": "ntPdsg",
            "state": s5_state,
            "remaining_seconds": s5_remain,
            "display_title": s5_title,
            "is_mock": False,
            "last_updated": now_str
        }

        # 6. [signal_06] 숭실대 농구장 앞 횡단보도 B (signal_05 100% 원본 참조)
        sig6 = {
            "id": "signal_06",
            "name": "숭실대 농구장 앞 횡단보도 B",
            "lat": 37.4951,
            "lng": 126.95855,
            "itstId": "2691",
            "field": "copy_05",
            "state": s5_state,
            "remaining_seconds": s5_remain,
            "display_title": s5_title,
            "is_mock": False,
            "last_updated": now_str
        }

        # 7. [signal_07] 숭실대 레지던스홀(기숙사) 앞: swPdsg/nwPdsg 또는 stPdsg 원본 실시간 매핑
        if phase_2691.get("swPdsgStatNm") is not None or timing_2691.get("swPdsgRmdrCs") is not None:
            s7_stat_raw = phase_2691.get("swPdsgStatNm")
            s7_rmdr_raw = timing_2691.get("swPdsgRmdrCs")
            s7_field = "swPdsg"
        elif phase_2691.get("nwPdsgStatNm") is not None or timing_2691.get("nwPdsgRmdrCs") is not None:
            s7_stat_raw = phase_2691.get("nwPdsgStatNm")
            s7_rmdr_raw = timing_2691.get("nwPdsgRmdrCs")
            s7_field = "nwPdsg"
        else:
            s7_stat_raw = st_stat_raw
            s7_rmdr_raw = st_rmdr_raw
            s7_field = "stPdsg"

        s7_state = parse_signal_state(s7_stat_raw)
        s7_remain = parse_remaining_seconds(s7_rmdr_raw)
        s7_title = "현재 초록불 남은 시간" if s7_state == "GREEN" else "다음 초록불까지 대기 시간"

        sig7 = {
            "id": "signal_07",
            "name": "숭실대 레지던스홀(기숙사) 앞 횡단보도",
            "lat": 37.49487,
            "lng": 126.9603,
            "itstId": "2691",
            "field": s7_field,
            "state": s7_state,
            "remaining_seconds": s7_remain,
            "display_title": s7_title,
            "is_mock": False,
            "last_updated": now_str
        }

        merged = [sig1, sig2, sig3, sig4, sig5, sig6, sig7]
        signal_cache.set(merged, is_fallback=False)
        logger.info(f"[API 2691 직접 바인딩 완료] 7개 신호등 원본 매핑 성공")
        return merged

    except RateLimitException:
        stale_data = signal_cache.get()
        if stale_data and len(stale_data) == len(SOONGSIL_PEDESTRIAN_SIGNALS):
            return stale_data
        fb_data = generate_fallback_mock_data()
        signal_cache.set(fb_data, is_fallback=True)
        return fb_data

    except Exception as exc:
        logger.error(f"실시간 API 결합 실패 -> Fallback 전환: {exc}")
        stale_data = signal_cache.get()
        if stale_data and len(stale_data) == len(SOONGSIL_PEDESTRIAN_SIGNALS):
            return stale_data
        fb_data = generate_fallback_mock_data()
        signal_cache.set(fb_data, is_fallback=True)
        return fb_data


# --------------------------------------------------------------------------
# 9. Folium 전용 뷰 헬퍼 (/map 엔드포인트 호환성 유지)
# --------------------------------------------------------------------------
def create_traffic_folium_map(signals: List[Dict[str, Any]]) -> folium.Map:
    center_lat, center_lng = validate_and_fix_lat_lng(INTERSECTION_CENTER[0], INTERSECTION_CENTER[1])
    m = folium.Map(location=[center_lat, center_lng], zoom_start=17, tiles="OpenStreetMap")
    for item in signals:
        lat, lng = validate_and_fix_lat_lng(item["lat"], item["lng"])
        color = "green" if item.get("state") == "GREEN" else "red"
        folium.Marker(
            location=[lat, lng],
            tooltip=f"{item['name']} ({item.get('state')} {item.get('remaining_seconds')}초)",
            popup=f"<b>{item['name']}</b><br>상태: {item.get('state')}<br>남은시간: {item.get('remaining_seconds')}초",
            icon=folium.Icon(color=color, icon="info-sign")
        ).add_to(m)
    return m
    return m


# --------------------------------------------------------------------------
# 10. 단일 페이지 통합 Leaflet 웹 대시보드 (직접 바인딩: iframe 포커스 드롭 0%)
# --------------------------------------------------------------------------
INDEX_TEMPLATE = """
<!DOCTYPE html>
<html lang="ko">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>숭실대학교 주변 보행신호등 실시간 현황 대시보드</title>
    <!-- Leaflet CDN (Folium과 동일한 공식 CDN 직접 로드) -->
    <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/leaflet@1.9.3/dist/leaflet.css"/>
    <script src="https://cdn.jsdelivr.net/npm/leaflet@1.9.3/dist/leaflet.js"></script>
    <style>
        * { box-sizing: border-box; margin: 0; padding: 0; }
        html, body {
            width: 100%;
            height: 100%;
            margin: 0;
            padding: 0;
            overflow: hidden;
            font-family: -apple-system, BlinkMacSystemFont, 'Pretendard', sans-serif;
            background: #F8FAFC;
        }
        header {
            height: 60px;
            background: #FFFFFF;
            border-bottom: 1px solid #E2E8F0;
            padding: 0 20px;
            display: flex;
            align-items: center;
            justify-content: space-between;
            box-shadow: 0 2px 6px rgba(0,0,0,0.04);
            position: relative;
            z-index: 1000;
        }
        .header-title-box {
            display: flex;
            align-items: center;
            gap: 12px;
        }
        .live-tag {
            background: #2ECC71;
            color: #FFFFFF;
            font-size: 11px;
            font-weight: 800;
            padding: 4px 8px;
            border-radius: 6px;
            letter-spacing: 0.5px;
            animation: pulse 2s infinite;
        }
        @keyframes pulse {
            0% { opacity: 1; }
            50% { opacity: 0.6; }
            100% { opacity: 1; }
        }
        .count-tag {
            background: #EEF2F6;
            color: #334155;
            font-size: 12px;
            font-weight: 700;
            padding: 4px 10px;
            border-radius: 12px;
        }
        h1 {
            font-size: 16px;
            font-weight: 800;
            color: #0F172A;
        }
        .header-controls {
            display: flex;
            align-items: center;
            gap: 12px;
            font-size: 13px;
        }
        .legend-item {
            display: flex;
            align-items: center;
            gap: 6px;
            font-weight: 600;
            color: #334155;
        }
        .legend-circle {
            width: 12px;
            height: 12px;
            border-radius: 50%;
        }
        .btn-admin {
            background: #3B82F6;
            color: white;
            border: 2px solid transparent;
            padding: 8px 16px;
            border-radius: 8px;
            font-weight: 800;
            font-size: 13px;
            cursor: pointer;
            transition: all 0.2s ease;
            box-shadow: 0 2px 4px rgba(37, 99, 235, 0.2);
        }
        .btn-admin:hover {
            background: #2563EB;
        }
        .btn-admin.active {
            background: #16A34A;
            border-color: #22C55E;
            box-shadow: 0 0 12px rgba(34, 197, 94, 0.5);
        }
        .btn-clear {
            background: #EF4444;
            color: white;
            border: none;
            padding: 8px 12px;
            border-radius: 8px;
            font-weight: 700;
            font-size: 12px;
            cursor: pointer;
        }
        .btn-clear:hover {
            background: #DC2626;
        }
        /* 관리자 툴바 */
        #admin-bar {
            display: none;
            height: 52px;
            background: #0F172A;
            color: #FFFFFF;
            padding: 0 20px;
            align-items: center;
            justify-content: space-between;
            box-shadow: 0 2px 8px rgba(0,0,0,0.25);
            position: relative;
            z-index: 999;
            border-bottom: 2px solid #F59E0B;
        }
        #admin-bar.visible {
            display: flex;
        }
        .admin-bar-left {
            display: flex;
            align-items: center;
            gap: 14px;
            font-size: 13px;
        }
        .selected-badge-tag {
            background: #F59E0B;
            color: #0F172A;
            padding: 4px 12px;
            border-radius: 6px;
            font-weight: 800;
            font-size: 12px;
        }
        .admin-bar-right {
            display: flex;
            align-items: center;
            gap: 8px;
        }
        .admin-bar-btn {
            border: none;
            border-radius: 6px;
            padding: 7px 14px;
            color: white;
            font-size: 12px;
            font-weight: 800;
            cursor: pointer;
            transition: all 0.15s ease;
        }
        .admin-bar-btn:hover {
            opacity: 0.9;
            transform: translateY(-1px);
        }
        .btn-save-pos {
            background: #16A34A;
            box-shadow: 0 0 10px rgba(22, 163, 74, 0.4);
        }
        .btn-copy-py {
            background: #0F766E;
        }
        .btn-reset-pos {
            background: #64748B;
        }
        #badge-size-slider {
            width: 110px;
            accent-color: #38BDF8;
            cursor: pointer;
            vertical-align: middle;
        }
        #toast {
            display: none;
            position: fixed;
            bottom: 24px;
            left: 50%;
            transform: translateX(-50%);
            background: rgba(15, 23, 42, 0.95);
            color: white;
            padding: 10px 24px;
            border-radius: 24px;
            font-size: 13px;
            font-weight: 700;
            z-index: 2000;
            box-shadow: 0 4px 16px rgba(0,0,0,0.35);
            pointer-events: none;
            border: 1px solid rgba(255, 255, 255, 0.2);
        }
        #map-container {
            width: 100%;
            height: calc(100vh - 60px);
            position: relative;
            overflow: hidden;
            transition: height 0.15s ease;
        }
        #map-container.with-admin-bar {
            height: calc(100vh - 112px);
        }
        #map {
            width: 100%;
            height: 100%;
        }
        /* 📌 선택 이모지 바운스 애니메이션 */
        @keyframes pin-bounce {
            0% { transform: translateX(-50%) translateY(0); }
            100% { transform: translateX(-50%) translateY(-6px); }
        }
        .custom-traffic-div-icon {
            overflow: visible !important;
            background: transparent !important;
            border: none !important;
        }
    </style>
    <!-- 배지 크기 동적 조절용 주입 스타일 태그 -->
    <style id="dynamic-badge-style">
        .signal-badge {
            width: 70px !important;
            height: 70px !important;
        }
    </style>
</head>
<body>
    <header>
        <div class="header-title-box">
            <span class="live-tag">실시간 LIVE</span>
            <h1>숭실대 지정 보행신호등(7개) 실시간 배지 현황</h1>
            <span class="count-tag">지정 7개 신호등 표출 중</span>
        </div>
        <div class="header-controls">
            <div class="legend-item">
                <span class="legend-circle" style="background: #2ECC71;"></span>
                <span>초록불 (남은초)</span>
            </div>
            <div class="legend-item">
                <span class="legend-circle" style="background: #E74C3C;"></span>
                <span>빨간불 (대기초)</span>
            </div>
            <button id="admin-toggle" class="btn-admin" type="button" onclick="toggleAdminMode();">🔧 관리자 모드 OFF</button>
            <button class="btn-clear" type="button" onclick="clearCache();">⚡ API 재호출</button>
        </div>
    </header>

    <!-- 관리자 툴바 -->
    <div id="admin-bar">
        <div class="admin-bar-left">
            <span id="selected-label" class="selected-badge-tag">배지 클릭하여 선택</span>
            <span style="color: #F8FAFC; font-weight: 600;">키보드 <b style="color: #FCD34D;">방향키(↑↓←→)</b>로 이동 (Shift: 5배속)</span>
            <span>|</span>
            <label for="badge-size-slider">배지 크기: <b id="badge-size-val" style="color: #38BDF8;">70px</b></label>
            <input id="badge-size-slider" type="range" min="40" max="120" value="70" step="2" oninput="changeBadgeSize(this.value);">
        </div>
        <div class="admin-bar-right">
            <button class="admin-bar-btn btn-save-pos" type="button" onclick="savePositions();">💾 현재 위치 저장</button>
            <button class="admin-bar-btn btn-copy-py" type="button" onclick="copyPythonCoordinates();">📋 파이썬용 좌표 복사</button>
            <button class="admin-bar-btn btn-reset-pos" type="button" onclick="resetCoordinates();">🔄 기본 위치로 초기화</button>
        </div>
    </div>

    <div id="map-container">
        <div id="map"></div>
    </div>

    <div id="toast"></div>

    <script>
        // ------------------------------------------------------------------
        // 1. 전역 상태 및 데이터 관리
        // ------------------------------------------------------------------
        let selectedMarker = null;       // 현재 선택된 Leaflet Marker 객체
        let selectedMarkerData = null;   // 현재 선택된 신호등 데이터 항목
        let adminEnabled = false;        // 관리자 모드 ON/OFF
        let currentBadgeSize = 70;       // 현재 배지 크기(px)
        const STORAGE_KEY = 'soongsil-signal-admin-settings-user-v1';

        // 서버에서 전달된 지정 7개 보행신호등 데이터 구조
        let SOONGSIL_SIGNALS = {{ signals | tojson }};
        const ORIGINAL_SIGNALS_BACKUP = JSON.parse(JSON.stringify(SOONGSIL_SIGNALS));

        // ------------------------------------------------------------------
        // 2. Leaflet 지도 초기화 (직접 렌더링 -> iframe 없음 -> 포커스 드롭 0%)
        // ------------------------------------------------------------------
        const map = L.map('map', {
            center: [{{ center[0] }}, {{ center[1] }}],
            zoom: 17,
            minZoom: 14,
            maxZoom: 19
        });

        L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png', {
            maxZoom: 19,
            attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>'
        }).addTo(map);

        // 숭실대 보행신호등 중심 기준점 앵커
        L.circleMarker([{{ center[0] }}, {{ center[1] }}], {
            radius: 8,
            color: '#0F172A',
            fillColor: '#334155',
            fillOpacity: 0.9,
            weight: 3
        }).addTo(map).bindTooltip('숭실대 지정 7개 보행신호등 중심 기준점');

        // 마커 객체 매핑 맵 { id: L.Marker }
        const markersMap = {};

        // ------------------------------------------------------------------
        // 3. 지정 7개 보행신호등 배지 마커 생성 및 클릭 이벤트 등록
        // ------------------------------------------------------------------
        function onBadgeWrapClick(id, event) {
            if (event) {
                event.stopPropagation();
            }
            const marker = markersMap[id];
            const item = SOONGSIL_SIGNALS.find(s => s.id === id);
            if (marker && item) {
                selectMarker(marker, item);
            }
        }

        function createBadgeHtml(item) {
            const isGreen = (item.state === 'GREEN');
            const bgColor = isGreen ? '#2ECC71' : '#E74C3C';
            const statusText = isGreen ? '초록불' : '빨간불';
            const descText = isGreen ? '남은시간' : '초록불까지';

            return `
            <div class="signal-marker-wrap" data-signal-id="${item.id}"
                onclick="onBadgeWrapClick('${item.id}', event);"
                onmousedown="event.stopPropagation();"
                ontouchstart="event.stopPropagation();"
                style="
                width: 160px;
                display: flex;
                flex-direction: column;
                align-items: center;
                justify-content: center;
                position: relative;
                pointer-events: auto;
                user-select: none;
                cursor: pointer;
            ">
                <!-- 텍스트 이름 라벨 -->
                <div class="signal-name-label" style="
                    max-width: 154px;
                    margin-bottom: 4px;
                    padding: 3px 8px;
                    border-radius: 6px;
                    background: rgba(15, 23, 42, 0.92);
                    color: #FFFFFF;
                    font-size: 11px;
                    font-weight: 800;
                    line-height: 1.2;
                    text-align: center;
                    white-space: normal;
                    word-break: keep-all;
                    box-shadow: 0 2px 6px rgba(0, 0, 0, 0.35);
                    border: 1px solid rgba(255, 255, 255, 0.25);
                    pointer-events: none;
                ">${item.name}</div>

                <!-- 원형 보행신호 배지 -->
                <div class="signal-badge" style="
                    display: flex;
                    flex-direction: column;
                    align-items: center;
                    justify-content: center;
                    background-color: ${bgColor};
                    border-radius: 50%;
                    border: 3px solid #FFFFFF;
                    box-shadow: 0 4px 14px rgba(0, 0, 0, 0.45);
                    color: #FFFFFF;
                    font-family: -apple-system, BlinkMacSystemFont, 'Pretendard', sans-serif;
                    text-align: center;
                    transition: transform 0.12s ease, outline 0.12s ease, box-shadow 0.12s ease;
                    position: relative;
                    z-index: 1000;
                ">
                    <span class="signal-status" style="font-size: 11px; font-weight: 700; line-height: 1.1; opacity: 0.95;">
                        ${statusText}
                    </span>
                    <span class="signal-remaining" style="font-size: 24px; font-weight: 900; line-height: 1.1; margin: 1px 0;">
                        ${item.remaining_seconds}
                    </span>
                    <span class="signal-desc" style="font-size: 10px; font-weight: 600; opacity: 0.85;">
                        ${descText}
                    </span>
                </div>
            </div>
            `;
        }

        // 마커 빌드 및 등록
        SOONGSIL_SIGNALS.forEach(function(item) {
            const divIcon = L.divIcon({
                className: 'custom-traffic-div-icon',
                iconSize: [160, 110],
                iconAnchor: [80, 65],
                html: createBadgeHtml(item)
            });

            const marker = L.marker([item.lat, item.lng], { icon: divIcon }).addTo(map);
            markersMap[item.id] = marker;

            // [요구사항 1] 각 배지 마커 생성 시 이벤트 등록 및 드래그 간섭 차단
            setTimeout(function() {
                const el = marker.getElement();
                if (el) {
                    L.DomEvent.disableClickPropagation(el);
                    L.DomEvent.disableScrollPropagation(el);
                    el.addEventListener('mousedown', function(e) { e.stopPropagation(); });
                    el.addEventListener('touchstart', function(e) { e.stopPropagation(); });
                    el.addEventListener('click', function(e) {
                        e.stopPropagation();
                        selectMarker(marker, item);
                    });
                }
            }, 0);

            marker.on('click', function(e) {
                if (e && e.originalEvent) {
                    e.originalEvent.stopPropagation();
                }
                selectMarker(marker, item);
            });
        });

        // 빈 지도 클릭 시 선택 해제
        map.on('click', function() {
            document.querySelectorAll('.selection-emoji').forEach(el => el.remove());
            document.querySelectorAll('.signal-badge').forEach(b => {
                b.style.outline = 'none';
                b.style.boxShadow = '0 4px 14px rgba(0, 0, 0, 0.45)';
                b.style.transform = '';
            });
            selectedMarker = null;
            selectedMarkerData = null;
            document.getElementById('selected-label').textContent = '배지 클릭하여 선택';
        });

        // ------------------------------------------------------------------
        // 4. [요구사항 1 & 2] 마커 클릭 시 선택 상태 활성화 및 상단 📌 이모지 동적 표출
        // ------------------------------------------------------------------
        function selectMarker(marker, item) {
            // 관리자 모드가 꺼져있다면 관리자 모드 자동 활성화 (사용자 편의 100% 보장)
            if (!adminEnabled) {
                toggleAdminMode();
            }

            // 1. 이전 선택되었던 마커의 📌 이모지 및 하이라이트 제거
            document.querySelectorAll('.selection-emoji').forEach(function(el) {
                el.remove();
            });
            document.querySelectorAll('.signal-badge').forEach(function(b) {
                b.style.outline = 'none';
                b.style.boxShadow = '0 4px 14px rgba(0, 0, 0, 0.45)';
                b.style.transform = '';
            });

            // 2. Active Marker 전역 상태 지정
            selectedMarker = marker;
            selectedMarkerData = item;

            // 3. 현재 선택된 마커 DOM 요소 획득
            const iconEl = marker.getElement();
            if (iconEl) {
                const wrap = iconEl.querySelector('.signal-marker-wrap') || iconEl;
                
                // [요구사항 2] 📌 선택 이모지 엘리먼트 즉시 동적 렌더링
                const emojiEl = document.createElement('div');
                emojiEl.className = 'selection-emoji';
                emojiEl.innerHTML = '📌';
                emojiEl.style.cssText = `
                    position: absolute;
                    top: -24px;
                    left: 50%;
                    transform: translateX(-50%);
                    font-size: 28px;
                    line-height: 1;
                    z-index: 9999;
                    pointer-events: none;
                    filter: drop-shadow(0 3px 6px rgba(0,0,0,0.7));
                    animation: pin-bounce 0.6s infinite alternate ease-in-out;
                `;
                wrap.appendChild(emojiEl);

                // 배지 둘레 노란 테두리 하이라이트
                const badgeEl = iconEl.querySelector('.signal-badge');
                if (badgeEl) {
                    badgeEl.style.outline = '4px solid #F59E0B';
                    badgeEl.style.boxShadow = '0 0 25px #F59E0B';
                    badgeEl.style.transform = 'scale(1.12)';
                }
            }

            // 4. UI 툴바 및 알림 표시
            document.getElementById('selected-label').textContent = '📌 선택됨: ' + item.name;
            showToast('📌 선택됨: ' + item.name + ' (키보드 방향키 ↑↓←→ 로 이동)');

            // 포커스 획득 (키보드 이벤트 즉시 수신 보장)
            window.focus();
            if (document.activeElement && document.activeElement.tagName === 'INPUT') {
                document.activeElement.blur();
            }
        }

        // ------------------------------------------------------------------
        // 5. [요구사항 3] 키보드 방향키 이동 로직 구현
        // ------------------------------------------------------------------
        window.addEventListener('keydown', function(e) {
            // selectedMarker가 존재할 때만 실행
            if (!selectedMarker || !selectedMarkerData) return;

            const targetKeys = ['ArrowUp', 'ArrowDown', 'ArrowLeft', 'ArrowRight'];
            if (targetKeys.indexOf(e.key) === -1) return;

            // 브라우저 기본 스크롤 동작 완벽 차단
            e.preventDefault();

            const curLatLng = selectedMarker.getLatLng();

            // Shift키를 누르고 방향키를 누르면 이동 속도가 5배(0.00025) 빨라짐
            const step = e.shiftKey ? 0.00025 : 0.00005;

            let newLat = curLatLng.lat;
            let newLng = curLatLng.lng;

            if (e.key === 'ArrowUp') newLat += step;
            else if (e.key === 'ArrowDown') newLat -= step;
            else if (e.key === 'ArrowLeft') newLng -= step;
            else if (e.key === 'ArrowRight') newLng += step;

            // [요구사항 3] selectedMarker.setLatLng 호출하여 지도 상에서 배지 즉각 이동
            selectedMarker.setLatLng([newLat, newLng]);

            // [요구사항 4] internal SOONGSIL_PEDESTRIAN_SIGNALS 데이터 구조 갱신
            selectedMarkerData.lat = Number(newLat.toFixed(7));
            selectedMarkerData.lng = Number(newLng.toFixed(7));

            const matchedSignal = SOONGSIL_SIGNALS.find(s => s.id === selectedMarkerData.id);
            if (matchedSignal) {
                matchedSignal.lat = selectedMarkerData.lat;
                matchedSignal.lng = selectedMarkerData.lng;
            }

            showToast('📌 ' + selectedMarkerData.name + ' (' + selectedMarkerData.lat.toFixed(6) + ', ' + selectedMarkerData.lng.toFixed(6) + ')');
        });

        // ------------------------------------------------------------------
        // 6. [요구사항 4] 갱신된 좌표 저장 및 콘솔/UI 바인딩 ([JSON 좌표 복사] 버튼)
        // ------------------------------------------------------------------
        function savePositions() {
            const positions = SOONGSIL_SIGNALS.map(s => ({
                id: s.id,
                name: s.name,
                lat: s.lat,
                lng: s.lng,
                itstId: s.itstId,
                field: s.field
            }));

            try {
                localStorage.setItem(STORAGE_KEY, JSON.stringify({
                    positions: positions,
                    size: currentBadgeSize
                }));
                showToast('💾 7개 신호등 위치가 저장되었습니다! (새로고침해도 유지)');
            } catch (err) {
                console.error('좌표 저장 실패:', err);
            }
        }

        function copyPythonCoordinates() {
            // 최신 이동 위치가 반영된 Python 배열 텍스트 생성
            const pythonText = 'SOONGSIL_PEDESTRIAN_SIGNALS = ' + JSON.stringify(
                SOONGSIL_SIGNALS.map(s => ({
                    id: s.id,
                    name: s.name,
                    lat: s.lat,
                    lng: s.lng,
                    itstId: s.itstId,
                    field: s.field
                })), null, 4
            );

            console.log('[최신 갱신된 좌표 목록]');
            console.log(pythonText);

            if (navigator.clipboard && navigator.clipboard.writeText) {
                navigator.clipboard.writeText(pythonText).then(() => {
                    alert('📋 최신 좌표가 Python SOONGSIL_PEDESTRIAN_SIGNALS 형식으로 클립보드에 복사되었습니다!\\n\\napp.py에 붙여넣으세요.');
                }).catch(() => {
                    prompt('아래 코드를 복사하세요:', pythonText);
                });
            } else {
                prompt('아래 코드를 복사하세요:', pythonText);
            }
        }

        function resetCoordinates() {
            if (!confirm('배지 위치와 크기를 원래 기본값으로 초기화하시겠습니까?')) return;
            localStorage.removeItem(STORAGE_KEY);
            ORIGINAL_SIGNALS_BACKUP.forEach(orig => {
                const m = markersMap[orig.id];
                if (m) m.setLatLng([orig.lat, orig.lng]);
                const s = SOONGSIL_SIGNALS.find(x => x.id === orig.id);
                if (s) {
                    s.lat = orig.lat;
                    s.lng = orig.lng;
                }
            });
            changeBadgeSize(70);
            document.getElementById('badge-size-slider').value = 70;
            showToast('🔄 원래 기본 위치로 초기화되었습니다.');
        }

        // 저장된 커스텀 위치 자동 복원
        function restoreSavedSettings() {
            try {
                const raw = localStorage.getItem(STORAGE_KEY);
                if (!raw) return;
                const settings = JSON.parse(raw);
                if (Array.isArray(settings.positions)) {
                    settings.positions.forEach(pos => {
                        const m = markersMap[pos.id];
                        if (m && Number.isFinite(pos.lat) && Number.isFinite(pos.lng)) {
                            m.setLatLng([pos.lat, pos.lng]);
                            const s = SOONGSIL_SIGNALS.find(x => x.id === pos.id);
                            if (s) {
                                s.lat = pos.lat;
                                s.lng = pos.lng;
                            }
                        }
                    });
                }
                if (settings.size) {
                    changeBadgeSize(settings.size);
                    document.getElementById('badge-size-slider').value = settings.size;
                }
            } catch (e) {
                console.error('설정 복원 실패:', e);
            }
        }
        restoreSavedSettings();

        // ------------------------------------------------------------------
        // 7. 배지 크기 실시간 조절 (CSS 태그 즉시 반영)
        // ------------------------------------------------------------------
        function changeBadgeSize(val) {
            currentBadgeSize = Math.max(40, Math.min(120, Number(val) || 70));
            document.getElementById('badge-size-val').textContent = currentBadgeSize + 'px';
            const scale = currentBadgeSize / 70.0;

            const styleEl = document.getElementById('dynamic-badge-style');
            if (styleEl) {
                styleEl.innerHTML = `
                    .signal-badge {
                        width: ${currentBadgeSize}px !important;
                        height: ${currentBadgeSize}px !important;
                    }
                    .signal-status {
                        font-size: ${Math.round(11 * scale)}px !important;
                    }
                    .signal-remaining {
                        font-size: ${Math.round(24 * scale)}px !important;
                    }
                    .signal-desc {
                        font-size: ${Math.round(10 * scale)}px !important;
                    }
                `;
            }
        }

        // ------------------------------------------------------------------
        // 8. 1초 단위 실시간 숫자 감소 카운트다운 (외부 API 0회 호출, 429 완전 방지)
        // ------------------------------------------------------------------
        setInterval(function() {
            SOONGSIL_SIGNALS.forEach(function(s) {
                if (s.remaining_seconds > 0) {
                    s.remaining_seconds -= 1;
                }
                updateBadgeDOM(s.id, s.state, s.remaining_seconds);
            });

            // [동기화] 4번은 3번과 100% 동일, 6번은 5번과 100% 동일
            const s3 = SOONGSIL_SIGNALS.find(s => s.id === 'signal_03');
            const s4 = SOONGSIL_SIGNALS.find(s => s.id === 'signal_04');
            if (s3 && s4) {
                s4.state = s3.state;
                s4.remaining_seconds = s3.remaining_seconds;
                updateBadgeDOM(s4.id, s4.state, s4.remaining_seconds);
            }

            const s5 = SOONGSIL_SIGNALS.find(s => s.id === 'signal_05');
            const s6 = SOONGSIL_SIGNALS.find(s => s.id === 'signal_06');
            if (s5 && s6) {
                s6.state = s5.state;
                s6.remaining_seconds = s5.remaining_seconds;
                updateBadgeDOM(s6.id, s6.state, s6.remaining_seconds);
            }
        }, 1000);

        function updateBadgeDOM(id, state, remaining) {
            const wrap = document.querySelector(`.signal-marker-wrap[data-signal-id="${id}"]`);
            if (!wrap) return;
            const badge = wrap.querySelector('.signal-badge');
            const status = wrap.querySelector('.signal-status');
            const remEl = wrap.querySelector('.signal-remaining');
            const desc = wrap.querySelector('.signal-desc');
            if (!badge || !status || !remEl || !desc) return;

            const isGreen = (state === 'GREEN');
            badge.style.backgroundColor = isGreen ? '#2ECC71' : '#E74C3C';
            status.textContent = isGreen ? '초록불' : '빨간불';
            remEl.textContent = String(remaining);
            desc.textContent = isGreen ? '남은시간' : '초록불까지';
        }

        // ------------------------------------------------------------------
        // 9. 관리자 모드 토글
        // ------------------------------------------------------------------
        function toggleAdminMode() {
            adminEnabled = !adminEnabled;
            const button = document.getElementById('admin-toggle');
            const adminBar = document.getElementById('admin-bar');
            const mapContainer = document.getElementById('map-container');

            if (adminEnabled) {
                button.textContent = '✨ 관리자 모드 ON (배지 선택 후 방향키 이동)';
                button.classList.add('active');
                adminBar.classList.add('visible');
                mapContainer.classList.add('with-admin-bar');
                map.invalidateSize();
                showToast('🎯 배지를 클릭해 선택한 후 키보드 방향키(↑↓←→)로 이동하세요.');
            } else {
                button.textContent = '🔧 관리자 모드 OFF';
                button.classList.remove('active');
                adminBar.classList.remove('visible');
                mapContainer.classList.remove('with-admin-bar');
                map.invalidateSize();
                document.getElementById('selected-label').textContent = '배지 클릭하여 선택';
            }
        }

        function showToast(msg) {
            const toast = document.getElementById('toast');
            toast.textContent = msg;
            toast.style.display = 'block';
            clearTimeout(window._toastTimer);
            window._toastTimer = setTimeout(() => { toast.style.display = 'none'; }, 2500);
        }

        // 캐시 강제 초기화
        function clearCache() {
            if (!confirm('캐시를 초기화하고 실시간 T-Data API를 재호출하시겠습니까?')) return;
            fetch('/clear-cache?format=json')
                .then(r => r.json())
                .then(() => {
                    showToast('⚡ 캐시가 초기화되었습니다. 실시간 데이터를 갱신합니다.');
                    setTimeout(() => window.location.reload(), 500);
                })
                .catch(e => console.error(e));
        }
    </script>
</body>
</html>
"""

@app.route("/")
def index():
    """메인 대시보드 (통합 Leaflet 대시보드 뷰)"""
    signals = get_merged_signal_data()
    return render_template_string(
        INDEX_TEMPLATE,
        signals=signals,
        center=INTERSECTION_CENTER
    )


@app.route("/map")
def map_view():
    """Folium 단독 뷰 호환 유지"""
    signals = get_merged_signal_data()
    folium_map = create_traffic_folium_map(signals)
    return folium_map.get_root().render()


@app.route("/clear-cache")
def clear_cache():
    """캐시 강제 초기화"""
    signal_cache.clear()
    print("[캐시 초기화] 메모리 캐시가 초기화되었습니다. 다음 요청 시 API를 즉시 호출합니다.")
    if request.args.get("format") == "json" or request.headers.get("X-Requested-With") == "XMLHttpRequest":
        return jsonify({
            "status": "success",
            "message": "메모리 캐시가 초기화되었습니다. 실시간 API를 즉시 재호출합니다."
        })
    return redirect("/")


@app.route("/api/signals")
def api_signals():
    """REST API: 숭실대 지정 7개 보행신호등 데이터 JSON 반환"""
    signals = get_merged_signal_data()
    return jsonify({
        "status": "success",
        "center": {"lat": INTERSECTION_CENTER[0], "lng": INTERSECTION_CENTER[1]},
        "count": len(signals),
        "traffic_lights": signals
    })


if __name__ == "__main__":
    port = int(os.getenv("PORT", 3000))
    debug = os.getenv("FLASK_DEBUG", "0") == "1"
    print("\n" + "=" * 60)
    print(f"[숭실대 지정 보행신호등 7개 MVP] 서버 기동")
    print(f"[접속 주소] http://127.0.0.1:{port}")
    print("=" * 60 + "\n")
    app.run(host="0.0.0.0", port=port, debug=debug)
