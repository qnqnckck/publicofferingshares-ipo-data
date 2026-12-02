"""Verify additions of future ordinary IPOs from saved DART and Naver evidence."""
from collections import Counter
from datetime import date, datetime, timedelta
from html import unescape
from pathlib import Path
import re
from urllib.parse import parse_qs, urlsplit

from check_verified_delta import base_json, git, issue_report, phase_errors, read_json, sha256


def require(condition, explanation):
    if not condition:
        raise ValueError(explanation)


def checked_path(root, relative):
    name = Path(relative)
    require(not name.is_absolute() and '..' not in name.parts, 'invalid evidence path')
    path = (root / name).resolve()
    require(root in path.parents and path.is_file(), 'missing or external evidence')
    return path


def verify_sources(record, root, as_of):
    event = record['event']
    company = event['company']
    ids = event['identifiers']
    receipt = record['receipt']
    require(record['timezone'] == 'Asia/Seoul' and record['language'] == 'ko', 'source locale')
    require(re.fullmatch(r'\d{14}', receipt) and re.fullmatch(r'\d{8}', ids['corpCode'])
            and re.fullmatch(r'[0-9A-Z]{6}', ids['stockCode']), 'source identifiers')
    evidence = record['sources']
    require(set(evidence) == {'main','general','summary','risk','corp','profile','naver'},
            'incomplete primary source set')
    paths = {}
    for key, item in evidence.items():
        url = urlsplit(item['url'])
        query = parse_qs(url.query)
        paths[key] = checked_path(root, item['rawFile'])
        require(item['httpStatus'] == 200 and sha256(paths[key]) == item['rawSha256'],
                f'{company} {key} raw evidence')
        start = datetime.fromisoformat(item['requestStartedAtKst'])
        end = datetime.fromisoformat(item['responseCompletedAtKst'])
        require(start.utcoffset() == end.utcoffset() == timedelta(hours=9)
                and start <= end and end.date().isoformat() == as_of, 'source timestamp')
        require(url.scheme == 'https' and not url.username and not url.password, 'source scheme')
        if key == 'naver':
            require(url.netloc == 'm.stock.naver.com' and url.path == '/front-api/ipo/detail'
                    and query.get('code') == ['A' + ids['stockCode']], 'Naver issuer URL')
        else:
            require(url.netloc == 'dart.fss.or.kr', 'DART source host')
            if key == 'profile':
                require(url.path == '/dsae001/selectPopup.ax' and query.get('selectKey') == [ids['corpCode']],
                        'DART corporation URL')
            else:
                path = '/dsaf001/main.do' if key == 'main' else '/report/viewer.do'
                require(url.path == path and query.get('rcpNo') == [receipt], 'DART receipt URL')
    nav = read_json(paths['naver'])['result']
    info, reg = nav['ipoInfo'], nav['registrationStatement']
    spac = event['securityType'] == 'SPAC'
    source_name = info['compName']
    if spac:
        require(info.get('gsrClass') == 'S' and source_name.endswith('기업인수목적')
                and company == source_name.removesuffix('기업인수목적')+'스팩', 'SPAC issuer')
    require(nav['ipoCode'] == 'A' + ids['stockCode'] and (spac or info['compName'] == company)
            and nav['listedExamination']['marketType'] == '코스닥' and event['market'] == 'KOSDAQ',
            'issuer identity and market')
    require(not any(info.get(k) for k in ['rwDate','pwDate','lcalDate']) and not nav.get('demandForecastingResult'),
            'withdrawn or result-bearing source requires separate review')
    for field, source in [('demandForecastStart','dfStartDate'),('demandForecastEnd','dfEndDate'),
                          ('subscriptionStart','poStartDate'),('subscriptionEnd','poEndDate'),('refundDate','refundDate')]:
        if spac and field in ('demandForecastStart','demandForecastEnd','refundDate'):
            # Some pre-subscription SPAC rows carry a prior year for these fields.
            # Validate the full DART dates below, and allow only an impossible
            # pre-filing date with matching month and day from the secondary source.
            if event[field] != info[source]:
                require(info[source] < info['regSmDate'] and info[source][4:] == event[field][4:],
                        'conflicting secondary date '+field)
        else:
            require(event[field] == info[source], field)
    start, end = event['subscriptionStart'], event['subscriptionEnd']
    require(date.fromisoformat(event['demandForecastStart']) <= date.fromisoformat(event['demandForecastEnd'])
            < date.fromisoformat(start) <= date.fromisoformat(end) <= date.fromisoformat(event['refundDate'])
            and as_of < start, 'date sequence or offering already active')
    require(event['id'] == company + '_' + start and '/' not in company and ids['normalizedCompany'] == company
            and ids['subscriptionKey'] == '_'.join([company,start.replace('-',''),end.replace('-','')]), 'wrong event ID')
    require((spac or event['securityType'] == 'IPO') and event['demandForecastDate'] == event['demandForecastStart']
            and event['listingDate'] is None and event['outcome'] is None and event['snapshots'] == []
            and event['sourceUrl'] == evidence['general']['url'], 'unexpected new record state')
    funds = event['fundamentals']
    require(set(funds) == {'priceBandMin','priceBandMax','floatRate','hasPutbackRight','putbackSummary','publicAllocationShares'},
            'unexpected initial field or missing field')
    require(0 < funds['priceBandMin'] == reg['hopePubStart'] <= funds['priceBandMax'] == reg['hopePubEnd']
            and 0 < funds['publicAllocationShares'] == reg['gnrlMinShares'], 'fundamental source mismatch')
    def plain(key):
        return ' '.join(unescape(re.sub(r'<[^>]+>', ' ', paths[key].read_text())).split())
    risk, general, summary = map(plain, ['risk','general','summary'])
    require(f"{funds['floatRate']*100:.2f}%" in risk and 0 < funds['floatRate'] <= 1, 'float source')
    if spac:
        from check_spac_disclosure import verify_spac_schedule
        verify_spac_schedule(event, paths, info)
    require(type(funds['hasPutbackRight']) is bool, 'invalid putback type')
    if funds['hasPutbackRight']:
        require('일반청약자는 상장일부터 3개월까지 환매청구권을 행사할 수 있습니다' in general
                and funds['putbackSummary'] == '일반청약자 상장일부터 3개월간 환매청구권 부여', 'putback term')
    else:
        require(re.search(r'환매청구권(?:을 부여하지|이 부여되지) 않',general)
                and funds['putbackSummary'] == '일반청약자 환매청구권 없음','putback absence')
    require(event['industry'] and event['industry'] in plain('profile') and event['leadManagers']
            and all(broker in summary for broker in event['leadManagers']), 'industry or underwriting source')
    require(f"{funds['priceBandMin']:,}원" in summary and f"{funds['priceBandMax']:,}원" in summary
            and f"{funds['publicAllocationShares']:,}주" in general, 'DART offering term mismatch')


def verify(repo, manifest_path, source_path, source_root, baseline_phase, candidate_phase,
           baseline_completeness, candidate_completeness):
    manifest = read_json(manifest_path)
    base = manifest['baseHead']
    rel_manifest = manifest_path.relative_to(repo).as_posix()
    require(rel_manifest.startswith('doc/verified-delta-manifests/') and git(repo,'rev-parse','HEAD') == base, 'candidate base')
    require(source_root in source_path.parents and sha256(source_path) == manifest['sourceDigest'], 'source package mismatch')
    records = read_json(source_path)['newOfferings']
    events = [r['event'] for r in records]
    ids = [e['id'] for e in events]
    companies = [e['company'] for e in events]
    require(events and ids == manifest['ids'] and events == manifest['expectedEvents'], 'expected new entries')
    for values in [ids,companies,[e['identifiers']['corpCode'] for e in events],[e['identifiers']['stockCode'] for e in events]]:
        require(len(set(values)) == len(events),'duplicate issuer or event')
    for record in records:
        verify_sources(record, source_root, manifest['asOfDate'])
    canonical = 'data/discovered/ipo_events.json'
    old = base_json(repo,base,canonical)
    for row in old['stocks']:
        for e in events:
            old_ids = row.get('identifiers') or {}
            require(row['id'] != e['id'] and row['company'] != e['company'] and not any(
                old_ids.get(k) == e['identifiers'][k] for k in ['stockCode','corpCode','subscriptionKey']), 'existing issuer or ID')
    require(read_json(repo/canonical) == {**old, 'stocks':old['stocks']+events}, 'non-target canonical drift')
    data = 'ipo_competition_data/'
    feeds = {data+x+'.json' for x in ['index','dashboard','upcoming']}
    feeds.update(data+'yearly/'+e['subscriptionStart'][:4]+'.json' for e in events)
    require(set(manifest['feedPaths']) == feeds,'incomplete feed routing')
    details = {data+'stocks/'+i+'.json' for i in ids}
    expected = feeds | details | {canonical,rel_manifest}
    actual = set(git(repo,'diff','--name-only',base,'--').splitlines()) | set(git(repo,'ls-files','--others','--exclude-standard').splitlines())
    require(actual == expected, f'file scope difference: {sorted(actual ^ expected)}')
    genfile = source_path.parent/'generation.json'
    require(sha256(genfile) == manifest['generationDigest'], 'generation record digest')
    generation = read_json(genfile)
    require(generation['status'] == 'completed' and generation['exitCode'] == 0 and
            generation['args'][1:3] == ['tool/ipo_competition_batch.dart','--backfill-years']
            and sha256(repo/'tool/ipo_competition_batch.dart') == generation['generatorSha256']
            and set(generation['outputs']) == feeds | details, 'native generation record')
    generated = source_path.parent/'native'
    for rel,digest in generation['outputs'].items():
        require(sha256(checked_path(generated.resolve(),rel)) == digest, 'native output digest')
    for event in events:
        rel = data+'stocks/'+event['id']+'.json'
        require(base_json(repo,base,rel) is None and sha256(repo/rel) == generation['outputs'][rel], 'existing or divergent detail')
        detail = read_json(repo/rel)
        for k,v in event.items():
            if k in {'fundamentals','identifiers'}:
                require(all(detail[k].get(f) == value for f,value in v.items()), 'detail terms or issuer identifiers')
            elif k != 'sourceUrl':
                require(detail[k] == v, 'detail '+k)
        require(all(v is None for k,v in detail['fundamentals'].items() if k not in event['fundamentals']), 'unverified result materialized')
    for rel in feeds:
        native = read_json(generated/rel)
        old = base_json(repo,base,rel)
        selected = {e['id'] for e in events if '/yearly/' not in rel or e['subscriptionStart'][:4] == Path(rel).stem}
        counts = Counter(r['id'] for r in native['stocks'])
        require(all(counts[i] == 1 for i in selected) and not any(r['id'] in ids for r in old['stocks']), 'invalid new feed membership')
        rank = {r['id']:i for i,r in enumerate(native['stocks'])}
        expected_rows = list(old['stocks'])
        for r in native['stocks']:
            if r['id'] in selected:
                pos = next((i for i,x in enumerate(expected_rows) if rank.get(x['id'],-1)>rank[r['id']]),len(expected_rows))
                expected_rows.insert(pos,r)
        require(read_json(repo/rel) == {**old,'generatedAt':native['generatedAt'],'stocks':expected_rows}, 'feed drift '+rel)
    for rel in ['active','recent']:
        path=repo/(data+rel+'.json')
        if path.exists():
            require(not any(r['id'] in ids for r in read_json(path)['stocks']), 'wrong lifecycle feed')
    bp,cp = phase_errors(baseline_phase),phase_errors(candidate_phase)
    for path,issues in [(baseline_phase,bp),(candidate_phase,cp)]:
        text = Path(path).read_text(encoding='utf-8-sig')
        totals = re.search(r'Local events: \d+; errors: (\d+); warnings: \d+',text)
        require(text.startswith('IPO monthly audit') and totals and int(totals[1])==len(issues),'incomplete phase audit')
    bc,bc_report = issue_report(baseline_completeness)
    cc,cc_report = issue_report(candidate_completeness)
    for report in [bc_report,cc_report]:
        require(report['asOfDate']==manifest['asOfDate'] and report['rangeStart']<=manifest['asOfDate']<report['rangeEndExclusive']
                and isinstance(report['fields'],list) and report['fields'] and type(report['issues']) is list
                and all(report['rangeStart']<=e['subscriptionStart']<report['rangeEndExclusive'] for e in events),'incomplete completeness audit')
    require(not(cp-bp or cc-bc),'new full audit errors')
    require(not any(any(n in msg for n in companies) for _,msg in cp) and not any(i[1] in ids for i in cc),'target audit errors')
    return dict(status='PASS',failures=[],baseHead=base,targetIds=ids,actualChangedPaths=sorted(actual),
                fullAudit=dict(baselinePhaseErrors=len(bp),candidatePhaseErrors=len(cp),newPhaseErrors=0,
                               baselineCompletenessErrors=len(bc),candidateCompletenessErrors=len(cc),newCompletenessErrors=0))


def check_new_offerings(repo, manifest_path, source_path, source_root, *reports):
    try:
        return verify(Path(repo).resolve(),Path(manifest_path).resolve(),Path(source_path).resolve(),
                      Path(source_root).resolve(),*reports)
    except (ValueError, KeyError, IndexError, TypeError, OSError) as error:
        return dict(status='FAIL',failures=[str(error)])
