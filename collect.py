"""공기업 통합조회 대시보드 - 데이터 수집기

실행: python collect.py            (전체 수집)
      python collect.py curated    (심화 자료만 다시 반영)
결과: gongdash.db (SQLite), data.js (대시보드가 읽는 파일)

출처
- 기관 목록·주요사업: ALIO 기관별 공시 https://www.alio.go.kr/organ/organDisclosureList.do
- 평균보수·재무·인원: ALIO 단일항목 통계 https://www.alio.go.kr/statisticsSearch/singleStatisticsSearch.do
- 채용공고: 공공데이터포털 공공기관 채용정보 API https://apis.data.go.kr/1051000/recruitment
- 심화 자료: curated/*.json (항목마다 출처 URL 포함)
"""
import concurrent.futures
import datetime
import glob
import json
import os
import re
import sqlite3
import sys
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "gongdash.db")
ALIO = "https://www.alio.go.kr"
RECRUIT_API = "https://apis.data.go.kr/1051000/recruitment/list"
YEARS = 3
UA = {"User-Agent": "Mozilla/5.0 (gongdash personal collector)"}

ORG_SRC = ALIO + "/organ/organDisclosureList.do"
STAT_SRC = ALIO + "/statisticsSearch/singleStatisticsSearch.do"
JOB_VIEW = "https://job.alio.go.kr/recruitview.do?idx="  # 공고 상세 (전형단계별 선발·응시인원, 경쟁률)
COMPET_CACHE = os.path.join(HERE, "cache", "compet.json")
COMPET_MAX = 6000  # 한 번 실행에 새로 읽을 공고 수 상한 (나머지는 다음 실행에)
COMPET_WORKERS = 4  # 동시 요청 수 (잡알리오 부담을 줄이려 작게 유지)

# 지표: [(보고서번호, 트리 경로에 포함될 문자열, 항목명)] - 앞 후보가 우선
METRICS = {
    "avg_pay": [("20601", "일반정규직", "1인당 평균 보수액")],
    "employees": [("20203", "일반정규직", "현원"), ("20203", "임직원수", "임직원 총계")],  # 현원 항목이 비어 있어 총계로 대체
    "new_hires": [("20403", "일반정규직", "일반정규직 총신규채용")],
    "assets": [("31203", "K-IFRS", "자산총계"), ("31203", "K-GAAP", "자산총계"), ("31203", "기금계정", "자산총계")],
    "liabilities": [("31203", "K-IFRS", "부채총계"), ("31203", "K-GAAP", "부채총계"), ("31203", "기금계정", "부채총계")],
    "equity": [("31203", "K-IFRS", "자본총계"), ("31203", "K-GAAP", "자본총계"), ("31203", "기금계정", "자본총계")],
    "revenue": [("31303", "고유사업>요약포괄손익계산서", "수익(매출액)"), ("31303", "고유사업>요약손익계산서", "매출"),
                  ("31303", "고유사업>요약연결포괄손익계산서", "수익(매출액)"), ("31303", "고유사업>요약연결손익계산서", "매출")],
    "op_income": [("31303", "고유사업>요약포괄손익계산서", "영업이익"), ("31303", "고유사업>요약손익계산서", "영업이익"),
                  ("31303", "고유사업>요약연결포괄손익계산서", "영업이익"), ("31303", "고유사업>요약연결손익계산서", "영업이익")],
    "net_income": [("31303", "고유사업>요약포괄손익계산서", "당기순이익"), ("31303", "고유사업>요약손익계산서", "당기순이익"),
                  ("31303", "고유사업>요약연결포괄손익계산서", "당기순이익"), ("31303", "고유사업>요약연결손익계산서", "당기순이익")],
}


def http(url, data=None, headers=None, tries=3):
    h = dict(UA, **(headers or {}))
    for i in range(tries):
        try:
            req = urllib.request.Request(url, data=data, headers=h)
            with urllib.request.urlopen(req, timeout=60) as r:
                return r.read().decode("utf-8")
        except Exception as e:  # 네트워크 일시 오류만 재시도
            if i == tries - 1:
                raise
            print("  재시도:", e)
            time.sleep(3)


def get_json(url, body=None):
    if body is None:
        return json.loads(http(url))
    return json.loads(http(url, json.dumps(body).encode(), {"Content-Type": "application/json"}))


def schema(con):
    con.executescript("""
    CREATE TABLE IF NOT EXISTS org(
      apba_id TEXT PRIMARY KEY, name TEXT, parent_id TEXT, type TEXT, ministry TEXT,
      region TEXT, address TEXT, homepage TEXT, founded TEXT, ceo TEXT, business TEXT,
      source_url TEXT, fetched_at TEXT);
    CREATE TABLE IF NOT EXISTS stat(
      apba_id TEXT, metric TEXT, year INTEGER, value REAL, unit TEXT, item_label TEXT,
      source_url TEXT, PRIMARY KEY(apba_id, metric, year));
    CREATE TABLE IF NOT EXISTS posting(
      sn INTEGER PRIMARY KEY, apba_id TEXT, org_name TEXT, title TEXT, begin TEXT, "end" TEXT,
      hire_type TEXT, recruit_se TEXT, headcount INTEGER, ncs TEXT, region TEXT, education TEXT,
      pref_cond TEXT, pref_detail TEXT, process TEXT, qualification TEXT, source_url TEXT);
    CREATE TABLE IF NOT EXISTS curated(
      apba_id TEXT, section TEXT, year TEXT, content TEXT, source_name TEXT, source_url TEXT, checked_at TEXT);
    CREATE TABLE IF NOT EXISTS compet(
      sn INTEGER PRIMARY KEY, units TEXT, fetched TEXT);
    CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
    """)


def collect_orgs(con):
    print("[1/3] 기관 목록")
    first = get_json(ALIO + "/organ/findOrganApbaList.json", {"pageNo": 1})["data"]["organList"]
    rows = {o["apbaId"]: o for o in first["result"]}
    for p in range(2, first["page"]["totalPage"] + 1):
        for o in get_json(ALIO + "/organ/findOrganApbaList.json", {"pageNo": p})["data"]["organList"]["result"]:
            rows[o["apbaId"]] = o
    now = datetime.datetime.now().isoformat(timespec="seconds")
    con.execute("DELETE FROM org")
    for o in rows.values():
        con.execute("INSERT INTO org VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", (
            o["apbaId"], o["apbaNa"], o.get("parnApbaId"), o.get("typeNa"), o.get("jidtNa"),
            o.get("addrCd"), o.get("addr1"), o.get("homepage"), o.get("fdate"), o.get("ceo"),
            (o.get("contents") or "").replace("&cr;", "\n").strip(), ORG_SRC, now))
    print("  기관", len(rows), "곳")


def collect_stats(con):
    print("[2/3] 평균보수·재무·인원 통계")
    m = re.search(r"GB_alioYear\s*=\s*['\"]?(\d{4})", http(STAT_SRC))
    base = int(m.group(1)) if m else datetime.date.today().year  # yy0 = base, yy5 = base-5
    tree = get_json(ALIO + "/statisticsSearch/findItemTreeList.json")["data"]
    by_id = {t["id"]: t for t in tree}

    def path(t):
        s, p = t["name"], by_id.get(t["pId"])
        while p and p["pId"] != "ROOT":
            s, p = p["name"] + ">" + s, by_id.get(p["pId"])
        return s

    leaves = [(t, path(t)) for t in tree if t.get("treeCode") and t["itmsNo"] != "GIREPORT"]
    con.execute("DELETE FROM stat")
    for metric, cands in METRICS.items():
        for form, part, name in cands:
            hit = next(((t, p) for t, p in leaves if t["reportFormNo"] == form and part in p and t["name"] == name), None)
            if not hit:
                print(f"  {metric}: 항목 없음 ({form} {part} {name})")
                continue
            t, p = hit
            rows, page = [], 1
            while True:  # countPerPage 최대 100
                url = (ALIO + f"/statisticsSearch/findSingleItemSearchList.json?pageNo={page}&countPerPage=100"
                       f"&reportFormNo={form}&itemNo={t['itmsNo']}")
                got = (get_json(url).get("data") or {}).get("result") or []
                rows += got
                if len(got) < 100:
                    break
                page += 1
            n = 0
            for r in rows:
                for i in range(6):
                    try:
                        val = float(str(r.get(f"yy{i}")).replace(",", ""))
                    except ValueError:
                        continue
                    # 앞 후보로 이미 들어간 값은 유지
                    n += con.execute("INSERT OR IGNORE INTO stat VALUES(?,?,?,?,?,?,?)", (
                        r["apbaId"], metric, base - i, val, r.get("itmsUnitNm"), p, STAT_SRC)).rowcount
            print(f"  {metric:12s} {p} -> {n}건")


def collect_postings(con, key):
    print("[3/3] 채용공고 (최근 %d년)" % YEARS)
    if not key:
        print("  config.txt에 DATA_GO_KR_KEY가 없어 건너뜁니다.")
        return
    cutoff = (datetime.date.today() - datetime.timedelta(days=365 * YEARS)).strftime("%Y%m%d")
    page, total = 1, 0
    while True:
        q = urllib.parse.urlencode({"numOfRows": 1000, "pageNo": page, "resultType": "json"})
        items = get_json(f"{RECRUIT_API}?serviceKey={key}&{q}").get("result") or []
        if not items:
            break
        old = 0
        for it in items:
            if (it.get("pbancBgngYmd") or "") < cutoff:
                old += 1
                continue
            con.execute("INSERT OR REPLACE INTO posting VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                it["recrutPblntSn"], it.get("pblntInstCd"), it.get("instNm"), it.get("recrutPbancTtl"),
                it.get("pbancBgngYmd"), it.get("pbancEndYmd"), it.get("hireTypeNmLst"), it.get("recrutSeNm"),
                it.get("recrutNope"), it.get("ncsCdNmLst"), it.get("workRgnNmLst"), it.get("acbgCondNmLst"),
                it.get("prefCondCn"), it.get("prefCn"), it.get("scrnprcdrMthdExpln"), it.get("aplyQlfcCn"),
                it.get("srcUrl")))
            total += 1
        print(f"  {page}쪽: 누적 {total}건")
        if old == len(items):  # 최신순 목록이라 한 쪽 전체가 기간 밖이면 종료
            break
        page += 1
        time.sleep(0.5)


def parse_compet(html):
    """공고 상세의 '전형단계별 채용정보' 표 -> [{unit, stages:[[단계, 선발, 응시, 확정일]], ratio}]"""
    m = re.search(r'<div id="tab-2"[^>]*>(.*?)</div>', html, re.S)
    if not m:
        return []
    num = lambda t: int(re.sub(r"\D", "", t)) if re.search(r"\d", t) else None
    units = []
    for tb in re.findall(r"<table.*?</table>", m.group(1), re.S):
        name = re.search(r'class="interviewName">(.*?)</th>', tb, re.S)
        stages, ratio = [], None
        for tr in re.findall(r"<tr>(.*?)</tr>", tb, re.S):
            tds = [re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", td)).strip() for td in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)]
            if len(tds) == 4:
                stages.append([tds[0], num(tds[1]), num(tds[2]), tds[3]])
            elif len(tds) == 2 and tds[0] == "경쟁률":
                r = re.search(r"([\d.,]+)\s*대\s*1", tds[1])
                ratio = float(r.group(1).replace(",", "")) if r else None
        if stages:
            units.append({"unit": re.sub(r"<[^>]+>|\s+", " ", name.group(1)).strip() if name else "",
                          "stages": stages, "ratio": ratio})
    return units


def collect_compet(con):
    """잡알리오 공고 상세에서 정규직 공고의 전형단계별 인원·경쟁률 수집 (cache/compet.json 에 누적)"""
    print("[4/4] 경쟁률 (잡알리오 공고 상세)")
    cache = json.load(open(COMPET_CACHE, encoding="utf-8")) if os.path.exists(COMPET_CACHE) else {}
    today = datetime.date.today()
    recent = (today - datetime.timedelta(days=180)).strftime("%Y%m%d")
    week_ago = (today - datetime.timedelta(days=7)).isoformat()
    todo = []
    for sn, ht, end in con.execute('SELECT sn, hire_type, "end" FROM posting ORDER BY begin DESC'):
        if "정규직" not in (ht or "").split(",") or (end or "") >= today.strftime("%Y%m%d"):
            continue  # 정규직 공고 중 접수가 끝난 것만
        c = cache.get(str(sn))
        done = c and any(st[0] == "최종" for u in c["u"] for st in u["stages"])
        # 결과가 아직 없고 최근 공고면 일주일마다 다시 확인
        if not c or (not done and (end or "") >= recent and c["t"] < week_ago):
            todo.append(sn)
    print(f"  확인할 공고 {len(todo)}건 (이번 실행 최대 {COMPET_MAX}건)")
    def fetch(sn):
        time.sleep(0.3)
        try:
            return sn, parse_compet(http(JOB_VIEW + str(sn)))
        except Exception as e:
            print("  건너뜀", sn, e)
            return sn, None
    n = 0
    with concurrent.futures.ThreadPoolExecutor(COMPET_WORKERS) as ex:
        for sn, units in ex.map(fetch, todo[:COMPET_MAX]):
            if units is None:
                continue
            cache[str(sn)] = {"t": today.isoformat(), "u": units}
            n += 1
            if n % 500 == 0:
                print(f"  {n}건 확인")
    os.makedirs(os.path.dirname(COMPET_CACHE), exist_ok=True)
    with open(COMPET_CACHE, "w", encoding="utf-8") as f:
        json.dump(cache, f, ensure_ascii=False, separators=(",", ":"))
    print(f"  새로 확인 {n}건, 누적 {len(cache)}건")


def load_compet(con):
    con.execute("DELETE FROM compet")
    if os.path.exists(COMPET_CACHE):
        for sn, c in json.load(open(COMPET_CACHE, encoding="utf-8")).items():
            if c["u"]:
                con.execute("INSERT INTO compet VALUES(?,?,?)", (int(sn), json.dumps(c["u"], ensure_ascii=False), c["t"]))


def load_raw(con):
    """브라우저로 받아 둔 raw/*.json 으로 DB 채우기 (python collect.py raw)"""
    raw = os.path.join(HERE, "raw")
    now = datetime.datetime.now().isoformat(timespec="seconds")
    orgs = json.load(open(os.path.join(raw, "raw_orgs.json"), encoding="utf-8"))
    con.execute("DELETE FROM org")
    for o in orgs:
        con.execute("INSERT INTO org VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", (
            o["apbaId"], o["apbaNa"], o.get("parnApbaId"), o.get("typeNa"), o.get("jidtNa"),
            o.get("addrCd"), o.get("addr1"), o.get("homepage"), o.get("fdate"), o.get("ceo"),
            (o.get("contents") or "").replace("&cr;", "\n").strip(), ORG_SRC, now))
    print("기관", len(orgs), "곳")
    con.execute("DELETE FROM stat")
    stat_files = sorted(glob.glob(os.path.join(raw, "raw_stats*.json")))  # raw_stats.json 이 먼저(우선)
    for item, st in ((it, st) for f in stat_files for st in [json.load(open(f, encoding="utf-8"))] for it in st["items"]):
        if item.get("missing"):
            continue
        n = 0
        for r in item["rows"]:
            for i, v in enumerate(r["v"]):
                try:
                    val = float(str(v).replace(",", ""))
                except ValueError:
                    continue
                n += con.execute("INSERT OR IGNORE INTO stat VALUES(?,?,?,?,?,?,?)", (
                    r["id"], item["metric"], st["base"] - i, val, r["unit"], item["label"], STAT_SRC)).rowcount
        print(f"  {item['metric']:12s} {item['label']} -> {n}건")
    for f in sorted(glob.glob(os.path.join(raw, "raw_postings*.json"))):
        for it in json.load(open(f, encoding="utf-8")):
            con.execute("INSERT OR REPLACE INTO posting VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
                it["recrutPblntSn"], it.get("pblntInstCd"), it.get("instNm"), it.get("recrutPbancTtl"),
                it.get("pbancBgngYmd"), it.get("pbancEndYmd"), it.get("hireTypeNmLst"), it.get("recrutSeNm"),
                it.get("recrutNope"), it.get("ncsCdNmLst"), it.get("workRgnNmLst"), it.get("acbgCondNmLst"),
                it.get("prefCondCn"), it.get("prefCn"), it.get("scrnprcdrMthdExpln"), it.get("aplyQlfcCn"),
                it.get("srcUrl")))
    print("공고", con.execute("SELECT COUNT(*) FROM posting").fetchone()[0], "건")


def load_curated(con):
    con.execute("DELETE FROM curated")
    n = 0
    for f in sorted(glob.glob(os.path.join(HERE, "curated", "*.json"))):
        d = json.load(open(f, encoding="utf-8"))
        for e in d["entries"]:
            con.execute("INSERT INTO curated VALUES(?,?,?,?,?,?,?)", (
                d["apba_id"], e["section"], e.get("year", ""), e["content"],
                e["source_name"], e["source_url"], d.get("checked_at", "")))
            n += 1
    print("심화 자료", n, "건 반영")


# 직렬군: 기관마다 다른 직렬 이름을 비슷한 것끼리 묶는다 (공고의 NCS 대분류 + 직렬명 키워드)
JOB_GROUPS = [
    ("사무·행정", ("경영.회계.사무",), r"사무|행정|경영|회계|재무|법정|상경"),
    ("IT·전산", ("정보통신",), r"전산|정보통신|정보기술|ICT|(?<![A-Za-z])IT(?![A-Za-z])|데이터|통신|소프트웨어"),
    ("전기·전자", ("전기.전자",), r"전기|전자|배전|송변전"),
    ("기계", ("기계",), r"기계|차량"),
    ("토목·건축", ("건설",), r"토목|건축|건설|조경|측량"),
    ("화학·환경", ("화학.바이오", "환경.에너지.안전"), r"화학|환경|수질|대기"),
    ("보건·복지", ("보건.의료", "사회복지.종교"), r"간호|요양|보건|의료|약무|복지"),
    ("운전·운송", ("운전.운송",), r"운전|승무|운송|관제"),
]


def job_groups(text, ncs=""):
    ncs_set = set((ncs or "").split(","))
    return [g for g, codes, pat in JOB_GROUPS if ncs_set & set(codes) or re.search(pat, text or "")]


def curated_groups(e, org_name):
    """심화 자료 한 건의 직렬: 본문 첫 [대괄호] 표시와 출처 제목에서 판단 (기관명은 빼고). 없으면 공통."""
    tag = re.match(r"\s*\[([^\]]*)\]", e["content"] or "")
    src = re.sub(r"\[[^\]]*\]", "", e["source_name"] or "").replace(org_name, "")
    return job_groups((tag.group(1) if tag else "") + " " + src)


def compact_units(units, post_groups):
    """[모집단위, 1차 응시, 최종 선발, 경쟁률, 직렬군]"""
    out = []
    for u in units:
        f, l = u["stages"][0], next((st for st in u["stages"] if st[0] == "최종"), None)
        out.append([u["unit"], f[2], l[1] if l else None, u["ratio"], job_groups(u["unit"]) or post_groups])
    return out


def export(con):
    """대시보드용 data.js 생성"""
    con.row_factory = sqlite3.Row
    stats, posts, cur = {}, {}, {}
    for r in con.execute("SELECT * FROM stat ORDER BY year"):
        stats.setdefault(r["apba_id"], {}).setdefault(r["metric"], []).append([r["year"], r["value"], r["unit"]])
    for r in con.execute("SELECT * FROM posting ORDER BY begin DESC, sn DESC"):
        posts.setdefault(r["apba_id"], []).append(dict(r))
    for r in con.execute("SELECT * FROM curated"):
        cur.setdefault(r["apba_id"], []).append(dict(r))
    comp = {r["sn"]: json.loads(r["units"]) for r in con.execute("SELECT * FROM compet")}
    out = []
    for r in con.execute("SELECT * FROM org ORDER BY name"):
        o = dict(r)
        ps = posts.get(o["apba_id"], [])
        regular = [p for p in ps if (p["hire_type"] or "").startswith("정규직")]
        # 전형·우대 예시는 일반 신입 정규직 공고를 우선 (보훈·장애·경력·전문 전형은 뒤로)
        general = [p for p in regular if p["recruit_se"] == "신입"
                   and not re.search(r"보훈|장애|경력|전문|고졸", p["title"] or "")]
        ref = (general or regular or ps)[:1]
        o["stats"] = stats.get(o["apba_id"], {})
        o["post_count"] = len(ps)
        o["regular_count"] = len(regular)
        for p in ps:
            p["g"] = job_groups(p["title"], p["ncs"])
        o["jobs"] = [g for g, _, _ in JOB_GROUPS if any(g in p["g"] for p in ps)]
        o["recent_posts"] = [{k: p[k] for k in ("title", "begin", "end", "hire_type", "recruit_se", "headcount",
                                                 "source_url", "g")} for p in ps[:30]]
        o["latest_regular"] = ({k: ref[0][k] for k in ("title", "begin", "process", "pref_cond", "pref_detail",
                                                         "source_url")} if ref else None)
        o["curated"] = cur.get(o["apba_id"], [])
        for e in o["curated"]:
            e["g"] = curated_groups(e, o["name"])
        # 경쟁률: 결과가 공개된 최근 정규직 공고 10건 (일반 신입 공고 우선)
        withc = [p for p in regular if p["sn"] in comp]
        withc.sort(key=lambda p: (p not in general, -int(p["begin"] or 0)))
        o["compet"] = [{"title": p["title"], "begin": p["begin"], "url": JOB_VIEW + str(p["sn"]),
                        "units": compact_units(comp[p["sn"]], p["g"])} for p in withc[:10]]
        out.append(o)
    meta = {"generated_at": datetime.datetime.now().isoformat(timespec="minutes"),
            "sources": {"org": ORG_SRC, "stat": STAT_SRC, "posting": RECRUIT_API}}
    with open(os.path.join(HERE, "data.js"), "w", encoding="utf-8") as f:
        f.write("window.GONGDASH = ")
        json.dump({"meta": meta, "orgs": out}, f, ensure_ascii=False)
        f.write(";\n")
    print("data.js 생성:", len(out), "기관")


def main():
    key = ""
    cfg = os.path.join(HERE, "config.txt")
    if os.path.exists(cfg):
        for line in open(cfg, encoding="utf-8"):
            if line.startswith("DATA_GO_KR_KEY="):
                key = line.split("=", 1)[1].strip()
    con = sqlite3.connect(DB)
    schema(con)
    only = sys.argv[1:]
    if "raw" in only:
        load_raw(con); con.commit()
    elif not only:
        try:  # 중간에 실패하면 이전 데이터를 그대로 둔다
            collect_orgs(con)
            collect_stats(con)
            collect_postings(con, key)
            con.commit()
            collect_compet(con)
        except Exception as e:
            con.rollback()
            print("수집 실패, 이전 데이터 유지:", e)
            sys.exit(1)
    load_curated(con)
    load_compet(con); con.commit()
    export(con)
    con.close()


if __name__ == "__main__":
    main()
