"""Validate a single earlier provider-timestamped observation without changing latest data."""
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path


def require(test, message):
    if not test:
        raise ValueError(message)


def verify_historical_broker(repo, spec, old, stock, evidence, root, changed_paths, manifest_path):
    """Return only after comparing the archived observation to the supplied provider bytes."""
    code = stock['identifiers']['stockCode']
    target = stock['id']
    detail = 'ipo_competition_data/stocks/' + target + '.json'
    raw_input = spec['inputPath']
    require(raw_input.startswith('data/broker_snapshots/') and Path(raw_input).name.startswith('20')
            and '..' not in Path(raw_input).parts, 'unrecognized canonical snapshot path')
    require(changed_paths == {detail, raw_input, Path(manifest_path).resolve().relative_to(repo).as_posix()},
            'historical insertion must touch only a new dated input, detail and manifest')
    require({k:v for k,v in old.items() if k!='snapshots'} == {k:v for k,v in stock.items() if k!='snapshots'},
            'historical insertion changed current fields')
    before, after = old['snapshots'],stock['snapshots']
    row=spec['snapshot']
    require(before and len(after)==len(before)+1 and after.count(row)==1 and row not in before, 'not exactly one new observation')
    require([x for x in after if x!=row]==before and after[-1]==before[-1], 'prior observations or latest changed')
    instant = datetime.fromisoformat(row['capturedAt'])
    times = [datetime.fromisoformat(x['capturedAt']) for x in after]
    require(instant.utcoffset()==timedelta(hours=9) and times==sorted(times) and instant<times[-1]
            and times.count(instant)==1, 'invalid, duplicate, or nonhistorical timestamp')
    require(row['source']=='naver_ipo_broker_close_observation', 'wrong observation source')
    meta=evidence['sources']['naver']
    require(row['sourceUrl']==meta['url']=='https://m.stock.naver.com/front-api/ipo/detail?code=A'+code, 'wrong provider or stock')
    raw=(root/meta['rawFile']).resolve()
    require(root in raw.parents and raw.is_file() and hashlib.sha256(raw.read_bytes()).hexdigest()==meta['rawSha256']
            and meta['httpStatus']==200,'invalid provider evidence')
    result=json.loads(raw.read_text())['result']; info=result['ipoInfo']
    require(result['ipoCode']=='A'+code and info['compName']==stock['company'] and info['poEndDate']==instant.date().isoformat()
            and info['poEndDate']==stock['subscriptionEnd'] and info['poStartDate']==stock['subscriptionStart'], 'wrong issuer or subscription window')
    managers=result['joinManagers']; require(len(managers)==1 and len(row['brokers'])==1,'requires single-broker offering')
    source=managers[0]; require(row['capturedAt']==source['updtTm']+'+09:00' and source['orgNm'] in stock['leadManagers'],'wrong provider time or lead manager')
    fields=['orgEqlShares','orgPrtShares','sbscNum','ttlCmptRatio','prtCmptRatio']
    for field in fields:
        val=source[field]
        require(type(val) in (int,float) and val>=0,'missing or invalid broker field')
    shares=source['orgEqlShares']+source['orgPrtShares']
    broker=dict(name=source['orgNm'],offeredShares=shares,subscribedShares=None,offerPrice=stock['fundamentals']['offerPrice'],
                depositRate=None,feeKrw=None,competitionRate=source['ttlCmptRatio'],equalCompetitionRate=None,
                proportionalCompetitionRate=source['prtCmptRatio'],equalAllocationShares=source['orgEqlShares'],
                proportionalAllocationShares=source['orgPrtShares'],expectedEqualShares=None,applicationCount=source['sbscNum'])
    require(row==dict(capturedAt=row['capturedAt'],source=row['source'],sourceUrl=row['sourceUrl'],brokers=[broker],
                      aggregate=dict(offeredShares=shares,subscribedShares=None,competitionRate=source['ttlCmptRatio'])), 'provider-field mismatch')
    canonical=json.loads((repo/raw_input).read_text())
    source_broker={key:value for key,value in broker.items() if key not in ('depositRate','feeKrw','equalCompetitionRate')}
    require(canonical==dict(schemaVersion=1,snapshots=[dict(id=target,company=stock['company'],capturedAt=row['capturedAt'],
            source=row['source'],sourceUrl=row['sourceUrl'],brokers=[source_broker],aggregateCompetitionRate=source['ttlCmptRatio'])]),
            'canonical observation mismatch')
