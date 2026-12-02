"""Additional primary-source checks for a proposed, single-price SPAC."""
import re
from html import unescape
from datetime import date

def verify_spac_schedule(event, paths, info):
    def plain(text):
        return ' '.join(unescape(re.sub(r'<[^>]+>', ' ', text)).split())

    def dates(text):
        return [date(int(y), int(m), int(d)).isoformat() for y,m,d in
                re.findall(r'(20\d\d)\s*년\s*(\d{1,2})\s*월\s*(\d{1,2})\s*일', text)]

    general = paths['general'].read_text()
    demand = set()
    for row in re.findall(r'<tr\b[^>]*>(.*?)</tr>', general, re.I|re.S):
        cells = [plain(x) for x in re.findall(r'<t[hd]\b[^>]*>(.*?)</t[hd]>',row,re.I|re.S)]
        if len(cells)>=2 and cells[0].replace(' ','')=='수요예측일시':
            demand.add(tuple(dates(cells[1])))
    text = plain(general)
    refunds = {v for m in re.findall(r'초과 청약증거금.{0,100}?주금납입기일 당일\s*\(([^)]*일).{0,10}?반환합니다',text)
               for v in dates(m)}
    if demand != {(event['demandForecastStart'],event['demandForecastEnd'])} or refunds != {event['refundDate']}:
        raise ValueError('DART SPAC demand or refund dates')
    if info['regSmDate'] >= event['demandForecastStart'] or event['refundDate'] != info['payupDate']:
        raise ValueError('SPAC filing/payment date sequence')
    price = event['fundamentals']['priceBandMin']
    if price != event['fundamentals']['priceBandMax'] or not re.search('공모희망가액인\\s*'+format(price,',')+'원',text):
        raise ValueError('SPAC proposed price')
