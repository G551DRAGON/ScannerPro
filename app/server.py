import depth,live,gzip,zlib
"""Loopback-only viewer. Only fixed public market endpoints are accepted."""
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import json,re,webbrowser,urllib.request as req,sys,ssl,socket,time
from pathlib import Path
from urllib.error import URLError,HTTPError
from urllib.parse import unquote
from threading import BoundedSemaphore
from email.utils import parsedate_to_datetime
base=Path(__file__).resolve().parent
rules=json.loads((base/'markets.json').read_text(encoding='utf8'))
limit=BoundedSemaphore(12)
class Fixed(req.HTTPRedirectHandler):
    def redirect_request(self,*a):return None
def allowed(url):
    return any(re.fullmatch(pattern,url) for pattern in rules)
def reject_constant(value):raise ValueError(value)
def read_json_body(res,maximum=12*1024*1024):
    enc=res.headers.get('Content-Encoding','identity').strip().lower()
    if enc=='gzip':
        with gzip.GzipFile(fileobj=res) as stream:return stream.read(maximum+1)
    if enc!='identity':raise ValueError('encoding')
    return res.read(maximum+1)

def load(url,meta,gate=limit):
    if not allowed(url):return 400,b'{}','URL'
    payload=None
    if url=='https://api.hyperliquid.xyz/info':payload=json.dumps({'type':'metaAndAssetCtxs' if meta else 'allMids'}).encode()
    if not gate.acquire(timeout=3):return 503,b'{}','busy'
    try:
        request=req.Request(url,data=payload,headers={'Accept':'application/json','Content-Type':'application/json','User-Agent':'ScannerLive/1.0','Accept-Encoding':'gzip'})
        with req.build_opener(Fixed).open(request,timeout=10) as res:
            data=read_json_body(res)
            if len(data)>12*1024*1024:return 502,b'{}','oversize'
            if res.headers.get('Date') and not meta and 'funding' not in url and 'instruments-info' not in url:
                try:
                    if time.time()-parsedate_to_datetime(res.headers['Date']).timestamp()>(12 if gate is not limit else 60):return 502,b'{}','old-response'
                except (TypeError,ValueError):pass
            json.loads(data.decode("utf8"),parse_constant=reject_constant)
            return 200,data,'ok'
    except HTTPError as e:return (e.code if e.code>=400 else 502),b'{}','HTTP-'+str(e.code)
    except URLError as e:return 502,b'{}',type(e.reason).__name__
    except TimeoutError:return 504,b'{}','timeout'
    except (ValueError,OSError,EOFError,zlib.error) as e:return 502,b'{}',type(e).__name__
    finally:gate.release()
TILE_URLS={
    'bybit':'https://api.bybit.com/v5/market/tickers?category=linear',
    'okx':'https://www.okx.com/api/v5/market/tickers?instType=SWAP',
    'binance':'https://fapi.binance.com/fapi/v1/ticker/price',
    'bitget':'https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES',
    'gate':'https://api.gateio.ws/api/v4/futures/usdt/tickers',
    'mexc':'https://contract.mexc.com/api/v1/contract/ticker',
    'bingx':'https://open-api.bingx.com/openApi/swap/v1/ticker/price',
    'kucoin':'https://api-futures.kucoin.com/api/v1/contracts/active',
    'htx':'https://api.hbdm.com/linear-swap-ex/market/detail/batch_merged',
    'bitunix':'https://fapi.bitunix.com/api/v1/futures/market/tickers',
    'crypto':'https://api.crypto.com/exchange/v1/public/get-tickers',
    'deribit':'https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=BTC&kind=future',
    'whitebit':'https://whitebit.com/api/v4/public/futures',
    'weex':'https://api-contract.weex.com/capi/v3/market/ticker/24hr',
    'phemex':'https://api.phemex.com/md/v2/ticker/24hr/all',
    'hyperliquid':'https://api.hyperliquid.xyz/info',
    'dydx':'https://indexer.dydx.trade/v4/perpetualMarkets',
    'jupiter':'https://api.jup.ag/price/v3?ids=cbbtcf3aa214zXHbiAZQwf4122FBYbraNdFqgw4iMij,7vfCXTUXx5WJV5JADk17DUJ4ksgau7utNKj4b963voxs,So11111111111111111111111111111111111111112,JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN,4k3Dyjzvzp8eMZWUXbBCjEvwSkkk59S5iCNLY3QrkX6R,jtojtomepa8beP8AuQc6eXt5FriJwfFMwQx2v2f9mCL,HZ1JovNiVvGrGNiiYvEozEVgZ58xaU3RKwX8eACQBCt3',
    'gmx':'https://arbitrum-api.gmxinfra.io/prices/tickers',
    'raydium':'https://api-v3.raydium.io/mint/price?mints=cbbtcf3aa214zXHbiAZQwf4122FBYbraNdFqgw4iMij,7vfCXTUXx5WJV5JADk17DUJ4ksgau7utNKj4b963voxs,So11111111111111111111111111111111111111112,JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN,4k3Dyjzvzp8eMZWUXbBCjEvwSkkk59S5iCNLY3QrkX6R,jtojtomepa8beP8AuQc6eXt5FriJwfFMwQx2v2f9mCL,HZ1JovNiVvGrGNiiYvEozEVgZ58xaU3RKwX8eACQBCt3',
}

# Browser requests never wait for an exchange. One shared REST request per venue.
import threading,queue
class TilePool:
    def __init__(self):
        self.lock=threading.Lock()
        self.rows={}
        self.pending=queue.Queue()
        self.gate=BoundedSemaphore(10)
        self.workers=0
    def worker(self):
        while True:
            i,row=self.pending.get()
            with self.lock:row['start']=live.now()
            self.refresh(i,row)
    def refresh(self,i,row):
        start=time.monotonic()
        try:
            code,data,status=load(TILE_URLS[i],False,self.gate)
            if code==200 and len(data)>4_000_000:code,status=502,'oversize'
            if code==200 and live.now()-row['start']>=12000:code,status=502,'Ответ устарел'
        except Exception as e:
            code,status=502,type(e).__name__
        with self.lock:
            elapsed=time.monotonic()-start
            delay=max(1.5,5-elapsed) if code==200 else 120 if code in (403,404,429,451) else min(15,1.5*2**min(4,row['fails']))
            row.update(running=False,stamp=row['start'],note=status,ms=round(elapsed*1000),
                       fails=0 if code==200 else row['fails']+1,due=time.monotonic()+delay+live.random.random()*.4,
                       raw=data if code==200 else None)
    def snapshot(self,path):
        args=path.split('/')[-1].split(',')
        if len(args)>len(TILE_URLS) or not all(re.fullmatch('[a-z]+:[0-9]{1,16}',x) for x in args):raise ValueError()
        ids=dict(x.split(':') for x in args)
        if not ids.keys()<=TILE_URLS.keys():raise ValueError()
        result={}
        with self.lock:
            for i,seen in ids.items():
                row=self.rows.setdefault(i,dict(running=False,stamp=0,note='Ожидание',ms=0,fails=0,due=0,raw=None))
                if not row['running'] and time.monotonic()>=row['due']:
                    row.update(start=live.now(),running=True)
                    self.pending.put((i,row))
                    if self.workers<min(10,len(self.rows)):
                        threading.Thread(target=self.worker,daemon=True).start()
                        self.workers+=1
                item={k:row[k] for k in ('start','stamp','note','ms','running')}
                item['retry']=max(0,round((row['due']-time.monotonic())*1000))
                if row['raw'] and row['stamp']!=int(seen):item['raw']=row['raw']
                result[i]=item
        # Compose the validated JSON payload without re-encoding large market arrays.
        return b'{'+b','.join(b'"'+i.encode()+b'":'+self.encode(item) for i,item in result.items())+b'}'
    @staticmethod
    def encode(item):
        raw=item.pop('raw',None)
        body=json.dumps(item).encode()
        return body if raw is None else body[:-1]+b',"data":'+raw+b'}'
tiles=TilePool()

# Fixed public derivatives endpoints. Share bulk responses across instruments and tabs.
import math,asyncio
from concurrent.futures import ThreadPoolExecutor
PRIORITY='binance bybit okx gate htx kucoin lbank bitunix blofin ourbit kraken bitrue mexc bitget bingx coinw bitfinex digifinex xt phemex poloniex'.split()
URLS={'binance': 'https://fapi.binance.com/fapi/v1/premiumIndex?symbol=BTCUSDT',
 'binanceq': 'https://fapi.binance.com/fapi/v1/ticker/24hr?symbol=BTCUSDT',
 'bingx': 'https://open-api.bingx.com/openApi/swap/v2/quote/premiumIndex?symbol=BTC-USDT',
 'bingxq': 'https://open-api.bingx.com/openApi/swap/v2/quote/ticker?symbol=BTC-USDT',
 'bitfinex': 'https://api-pub.bitfinex.com/v2/status/deriv?keys=ALL',
 'bitfinexq': 'https://api-pub.bitfinex.com/v2/tickers?symbols=ALL',
 'bitget': 'https://api.bitget.com/api/v2/mix/market/current-fund-rate?symbol=BTCUSDT&productType=USDT-FUTURES',
 'bitgetq': 'https://api.bitget.com/api/v2/mix/market/ticker?symbol=BTCUSDT&productType=USDT-FUTURES',
 'bitrue': 'https://fapi.bitrue.com/fapi/v1/ticker?contractName=E-BTC-USDT',
 'bitunix': 'https://fapi.bitunix.com/api/v1/futures/market/funding_rate?symbol=BTCUSDT',
 'bitunixq': 'https://fapi.bitunix.com/api/v1/futures/market/tickers',
 'blofin': 'https://openapi.blofin.com/api/v1/market/funding-rate?instId=BTC-USDT',
 'blofinq': 'https://openapi.blofin.com/api/v1/market/tickers',
 'bybit': 'https://api.bybit.com/v5/market/tickers?category=linear&symbol=BTCUSDT',
 'coinw': 'https://api.coinw.com/v1/perpumPublic/tickers',
 'coinwf': 'coinw:BTC',
 'digifinex': 'https://openapi.digifinex.com/swap/v2/public/tickers',
 'digifinexf': 'https://openapi.digifinex.com/swap/v2/public/funding_rate?instrument_id=BTCUSDTPERP',
 'gate': 'https://api.gateio.ws/api/v4/futures/usdt/contracts/BTC_USDT',
 'gateq': 'https://api.gateio.ws/api/v4/futures/usdt/tickers?contract=BTC_USDT',
 'htx': 'https://api.hbdm.com/linear-swap-api/v1/swap_funding_rate?contract_code=BTC-USDT',
 'htxq': 'https://api.hbdm.com/linear-swap-ex/market/detail/merged?contract_code=BTC-USDT',
 'kraken': 'https://futures.kraken.com/derivatives/api/v3/tickers',
 'kucoin': 'https://api-futures.kucoin.com/api/v1/contracts/active',
 'lbank': 'https://lbkperp.lbank.com/cfd/openApi/v1/pub/marketData?productGroup=SwapU',
 'mexc': 'https://contract.mexc.com/api/v1/contract/funding_rate/BTC_USDT',
 'mexcq': 'https://contract.mexc.com/api/v1/contract/ticker',
 'okx': 'https://www.okx.com/api/v5/public/funding-rate?instId=BTC-USDT-SWAP',
 'okxq': 'https://www.okx.com/api/v5/market/ticker?instId=BTC-USDT-SWAP',
 'ourbit': 'https://contract.ourbit.com/api/v1/contract/funding_rate/BTC_USDT',
 'ourbitq': 'https://contract.ourbit.com/api/v1/contract/ticker',
 'phemex': 'https://api.phemex.com/md/v2/ticker/24hr/all',
 'poloniex': 'https://api.poloniex.com/v3/market/tickers',
 'poloniexf': 'https://api.poloniex.com/v3/market/fundingRate?symbol=BTC_USDT_PERP',
 'xt': 'https://fapi.xt.com/future/market/v1/public/q/funding-rate?symbol=btc_usdt',
 'xtq': 'https://fapi.xt.com/future/market/v1/public/q/tickers'}
def number(x):
    try:
        n=float(x)
        if math.isfinite(n):return n
    except (ValueError,TypeError,OverflowError):pass

def instrument(i,s,j):
    b=s[:-4]
    underscore=b+'_USDT'
    dash=b+'-USDT'
    xbt='XBT' if b=='BTC' else b
    key={'kucoin':xbt+'USDTM','okx':dash+'-SWAP','htx':dash,'blofin':dash,'bingx':dash,
         'mexc':underscore,'ourbit':underscore,'gate':underscore,'xt':underscore.lower(),
         'kraken':'PF_'+xbt+'USD','bitfinex':'t'+b+'F0:USTF0','bitrue':'E-'+b+'-USDT',
         'digifinex':s+'PERP','poloniex':underscore+'_PERP'}.get(i,s)
    if i=='bitfinex':return next(x for x in j if x[0]==key)
    if i=='bybit':rows=j['result']['list']
    elif i=='phemex':rows=j.get('result') or j.get('data')
    elif i=='kraken':rows=j['tickers']
    elif i=='xt':rows=j['result']
    elif i=='htx' and 'tick' in j:
        if j.get('ch')!='market.'+dash+'.detail.merged':raise ValueError()
        return j['tick']
    else:rows=j.get('data',j) if isinstance(j,dict) else j
    field={'okx':'instId','blofin':'instId','gate':'contract','htx':'contract_code','coinw':'name',
           'digifinex':'instrument_id','poloniex':'s','bitrue':'contractName'}.get(i,'symbol')
    if i=='xt' and isinstance(rows,list):field='s'
    if isinstance(rows,list):return next(x for x in rows if x.get(field)==key)
    if not isinstance(rows,dict) or rows.get(field,key)!=key:raise ValueError()
    return rows

# Turnover in quote currency. A tilde denotes base units requiring conversion.
VOLUME={
 'binance':('lastPrice','quoteVolume'),'bybit':('lastPrice','turnover24h'),'okx':('last','~volCcy24h'),
 'gate':('last','volume_24h_quote'),'htx':('close','trade_turnover'),'kucoin':('lastTradePrice','turnoverOf24h'),
 'lbank':('lastPrice','turnover'),'bitunix':('lastPrice','quoteVol'),'blofin':('last','~volCurrency24h'),
 'ourbit':('lastPrice','amount24'),'kraken':('last','volumeQuote'),'bitrue':('last','quoteVolume'),
 'mexc':('lastPrice','amount24'),'bitget':('lastPr','quoteVolume'),'bingx':('lastPrice','quoteVolume'),
 'coinw':('last_price','~total_volume'),'digifinex':('last','turnover_24h'),'xt':('c','v'),
 'phemex':('lastRp','turnoverRv'),'poloniex':('c','amt')}
def ticker(i,x):
    if i=='bitfinex':p,v,approx=number(x[7]),number(x[8]),True
    else:
        a,b=VOLUME[i]
        p,v,approx=number(x.get(a,x.get('closeRp') if i=='phemex' else None)),number(x.get(b.lstrip('~'))),b.startswith('~')
    if not p or p<0:p=None
    if approx:v=number(v*p) if p and v is not None else None
    if v is not None and v<0:v=None
    return dict(price=p,turnover=v,approx=approx)

FUND={
 'binance':('lastFundingRate','nextFundingTime',''),'bybit':('fundingRate','nextFundingTime','fundingIntervalHour'),
 'okx':('fundingRate','fundingTime',''),'gate':('funding_rate','funding_next_apply','funding_interval'),
 'htx':('funding_rate','funding_time',''),'kucoin':('fundingFeeRate','nextFundingRateDateTime','fundingRateGranularity'),
 'lbank':('fundingRate','nextFeeTime','positionFeeTime'),'bitunix':('fundingRate','nextFundingTime','fundingInterval'),
 'blofin':('fundingRate','fundingTime','fundingInterval'),'ourbit':('fundingRate','nextSettleTime','collectCycle'),
 'kraken':('relativeFundingRate','',''),'mexc':('fundingRate','nextSettleTime','collectCycle'),
 'bitget':('fundingRate','nextUpdate','fundingRateInterval'),'bingx':('lastFundingRate','nextFundingTime','fundingIntervalHours'),
 'coinw':('r','nt',''),'digifinex':('next_funding_rate','next_funding_time',''),
 'xt':('fundingRate','nextCollectionTime','collectionInternal'),'phemex':('fundingRateRr','nextFundingTime',''),
 'poloniex':('nFR','nFT','')}
def funding(i,x):
    if i=='bitfinex':r,t,h=number(x[9]),number(x[8]),None
    else:
        a,b,c=FUND[i]
        r,t,h=map(lambda k:number(x.get(k)),(a,b,c))
        if i=='bitunix' and r is not None:r/=100
        if i=='kraken':h=1
        if i=='blofin' and x.get('fundingIntervalUnit','hour')!='hour':h=None
        if h:h/=dict(gate=3600,lbank=3600,kucoin=3600000).get(i,1)
        if t and t<1e11:t*=1000
        if i in ('okx','htx','digifinex','poloniex') and t:
            other=number(x.get(dict(okx='nextFundingTime',htx='next_funding_time',digifinex='funding_time',poloniex='fT')[i]))
            if other:h=abs(other-t)/3600000
    return dict(rate=r if r is not None and abs(r)<1 else None,next=t if t and t<1e14 else None,
                hours=h if h and 0<h<=24 else None)

async def coinw_rate(base):
    import aiohttp
    async with aiohttp.ClientSession(trust_env=True) as session:
        async with session.ws_connect('wss://ws.futurescw.com/perpum') as ws:
            await ws.send_json(dict(event='sub',params=dict(biz='futures',pairCode=base,type='funding_rate')))
            for _ in range(6):
                msg=await ws.receive_json()
                if str(msg.get('pairCode','')).upper()==base and isinstance(msg.get('data'),dict) and 'r' in msg['data']:
                    return msg['data']
    raise ValueError()

class MarketCache:
    def __init__(self):
        self.lock=threading.Lock()
        self.pool=ThreadPoolExecutor(8,thread_name_prefix='markets')
        self.pending=set()
        self.cache={}
    def fetch(self,url):
        ts=live.now()
        data=None
        error=''
        try:
            if url.startswith('coinw:'):
                async def run():return await asyncio.wait_for(coinw_rate(url[6:]),8)
                data=asyncio.run(run())
            else:
                request=req.Request(url,headers={'Accept':'application/json','Accept-Encoding':'gzip','User-Agent':'ScannerPro/1.3'})
                with req.build_opener(Fixed).open(request,timeout=8) as response:
                    raw=read_json_body(response)
                    if len(raw)>12*1024*1024:raise ValueError()
                    if response.headers.get('Date'):
                        ts=min(ts,int(parsedate_to_datetime(response.headers['Date']).timestamp()*1000))
                    data=json.loads(raw,parse_constant=reject_constant)
        except HTTPError as e:error='HTTP '+str(e.code)
        except Exception as e:error=type(e).__name__
        with self.lock:
            self.pending.discard(url)
            if len(self.cache)>=160 and url not in self.cache:self.cache.pop(next(iter(self.cache)))
            retry=120000 if error in ('HTTP 429','HTTP 403','HTTP 451') else 15000
            self.cache[url]=(data,ts,error,live.now()+retry if error else live.now()+4000)
    def get(self,url,ttl):
        with self.lock:
            data,ts,err,retry=self.cache.get(url,(None,0,'',0))
            age=live.now()-ts
            if age>=ttl and live.now()>=retry and url not in self.pending and len(self.pending)<84:
                self.pending.add(url)
                self.pool.submit(self.fetch,url)
            if age>90000:data=None
            return data,ts,err or ('Запрос…' if data is None else '')
    def read(self,path):
        _,_,symbol,venues,mode=path.split('/')
        ids=venues.split(',')
        if not re.fullmatch('[A-Z0-9]{1,28}USDT',symbol) or not 1<=len(ids)<=21 or not set(ids)<=set(PRIORITY) or mode not in ('tiles','full','volume','rate'):raise ValueError('Проверь параметры')
        out={}
        for i in ids:
            row=out[i]=dict(quote='USD' if i=='kraken' else 'USDT')
            for kind in ('q','f'):
                if kind=='f' and (mode in ('tiles','volume') or i=='bitrue'):continue
                if kind=='q' and mode=='rate':continue
                template=URLS.get(i+kind,URLS.get(i))
                url=template.replace('BTC',symbol[:-4]).replace('btc',symbol[:-4].lower())
                data,ts,err=self.get(url,6000 if mode=='tiles' else 30000)
                row[kind+'Ts']=ts
                if data is not None:
                    try:
                        x=instrument(i,symbol,data)
                        parsed=(ticker if kind=='q' else funding)(i,x)
                        row.update(parsed)
                        if kind=='f' and i=='kucoin' and not parsed['next']:
                            remaining=number(x.get('nextFundingRateTime'))
                            if remaining and 0<remaining<=86400000:
                                row['estimatedTime']=True
                                row['next']=parsed['next']=round((ts+remaining)/60000)*60000
                        if kind=='f' and parsed['next'] and parsed['next']<=live.now():
                            self.get(url,5000)
                            row['rate']=None
                            err='Обновление периода'
                        elif parsed['price' if kind=='q' else 'rate'] is None:err='Нет данных'
                    except (KeyError,IndexError,TypeError,ValueError,StopIteration,AttributeError):err='Нет контракта или данных'
                row[kind+'Error']=err
        return out
markets=MarketCache()

# Whole-market reads: one fixed endpoint per venue, regardless of symbol count.
RATES={
 'binance':'https://fapi.binance.com/fapi/v1/premiumIndex',
 'bybit':TILE_URLS['bybit'],
 'gate':'https://api.gateio.ws/api/v4/futures/usdt/contracts',
 'htx':'https://api.hbdm.com/linear-swap-api/v1/swap_batch_funding_rate',
 'bitunix':'https://fapi.bitunix.com/api/v1/futures/market/funding_rate/batch',
 'blofin':'https://openapi.blofin.com/api/v1/market/funding-rate',
 'bitget':'https://api.bitget.com/api/v2/mix/market/current-fund-rate?productType=USDT-FUTURES',
 'bingx':'https://open-api.bingx.com/openApi/swap/v2/quote/premiumIndex',
 'mexc':'https://contract.mexc.com/api/v1/contract/funding_rate',
 'ourbit':'https://contract.ourbit.com/api/v1/contract/funding_rate',
 **{i:URLS[i] for i in ('lbank','kucoin','bitfinex','phemex')}}
VOLUMES={**{i:TILE_URLS[i] for i in ('okx','gate','bybit','htx','bitget','bitunix','kucoin','mexc','phemex')},
 'bingx':'https://open-api.bingx.com/openApi/swap/v2/quote/ticker',
 'binance':'https://fapi.binance.com/fapi/v1/ticker/24hr',
 'lbank':URLS['lbank'],**{i:URLS[i+'q'] for i in ('blofin','bitfinex','ourbit','xt')}}
TOPS={'binance':('bidPrice','askPrice'),'bybit':('bid1Price','ask1Price'),'gate':('highest_bid','lowest_ask'),
      'okx':('bidPx','askPx'),'htx':('bid','ask'),'bitget':('bidPr','askPr'),'bingx':('bidPrice','askPrice'),
      'mexc':('bid1','ask1'),'blofin':('bidPrice','askPrice'),'phemex':('bidRp','askRp')}
def bulk_rows(i,data):
    if isinstance(data,list):return data
    if i=='bybit':return data['result']['list']
    if i=='htx' and 'ticks' in data:return data['ticks']
    return data.get('data') or data.get('result') or []

def bulk_symbol(i,x):
    if i=='bitfinex':
        if not x[0].startswith('t') or not x[0].endswith('F0:USTF0'):return
        s=x[0][1:-8]+'USDT'
    elif i=='kucoin':
        s=x['symbol']
        if not s.endswith('USDTM'):return
        s='BTCUSDT' if s=='XBTUSDTM' else s[:-1]
    elif i=='okx':
        if not x['instId'].endswith('-USDT-SWAP'):return
        s=x['instId'][:-10]+'USDT'
    else:
        key={'gate':'name' if 'name' in x else 'contract','htx':'contract_code','blofin':'instId','xt':'s'}.get(i,'symbol')
        v=x[key].upper()
        if x.get('in_delisting') or x.get('business_type','swap')!='swap':return
        s=v[:-5]+'USDT' if v.endswith(('_USDT','-USDT')) else v
    if re.fullmatch('[A-Z0-9]{1,28}USDT',s):return s

def collect_bulk(i,kind,data,ts):
    result={}
    for x in bulk_rows(i,data):
        try:
            s=bulk_symbol(i,x)
            if not s:continue
            if kind=='rates':
                f=funding(i,x)
                if f['rate'] is None:continue
                if i=='kucoin' and not f['next']:
                    ms=number(x.get('nextFundingRateTime'))
                    if ms and 0<ms<=86400000:f['next']=round((ts+ms)/60000)*60000
                if f['next'] and f['next']<=live.now():continue
                result[s]=[f['rate'],f['next'],f['hours']]
            elif kind=='turn':
                q=ticker(i,x)
                if q['turnover'] is not None:result[s]=[q['turnover'],q['approx']]
            else:
                def price(key):
                    v=x[key]
                    return number(v[0] if isinstance(v,list) else v)
                bid,ask=map(price,TOPS[i])
                stamp=number(x.get('ts') or x.get('cur_time') or x.get('time') or x.get('closeTime'))
                if stamp and stamp>1e12 and stamp<ts-12000:continue
                if bid and ask and 0<bid<ask:result[s]=[bid,ask]
        except (KeyError,IndexError,ValueError,TypeError,AttributeError,ArithmeticError):continue
    return result

overview=MarketCache()
def universe(path,cache=overview):
    _,_,kind,venues=path.split('/')
    ids=venues.split(',')
    if kind not in ('rates','tops','turn') or not 1<=len(ids)<=21 or not set(ids)<=set(PRIORITY):raise ValueError('Параметры обзора')
    out={}
    for i in set(ids):
        if kind=='tops' and i not in TOPS:continue
        url=(RATES if kind=='rates' else VOLUMES).get(i)
        if kind=='tops' and i=='binance':url='https://fapi.binance.com/fapi/v1/ticker/bookTicker'
        if not url:continue
        data=None
        if cache is overview and url==TILE_URLS.get(i):
            with tiles.lock:
                row=tiles.rows.get(i,{})
                raw,ts=row.get('raw'),row.get('stamp',0)
            if raw and 0<=live.now()-ts<7000:
                data=json.loads(raw)
                error=''
        if data is None:data,ts,error=cache.get(url,4000 if kind=='tops' else 30000)
        if not data or live.now()-ts>(12000 if kind=='tops' else 75000):
            out[i]=[ts,{},error or 'Устарело']
            continue
        try:rows=collect_bulk(i,kind,data,ts)
        except (KeyError,ValueError,TypeError,AttributeError):rows={}
        out[i]=[ts,rows,error or ('' if rows else 'Нет данных')]
    return out

class Viewer(BaseHTTPRequestHandler):
    def log_message(self,*a):pass
    def local_action(self):
        host='127.0.0.1:'+str(self.server.server_port)
        return (self.headers.get('Host')==host and self.headers.get('X-Scanner')=='1'
                and self.headers.get('Sec-Fetch-Site','same-origin')=='same-origin'
                and hasattr(self.server,'manager'))
    def do_POST(self):
        if not self.local_action() or self.headers.get('Origin')!='http://'+self.headers['Host']:
            return self.send_error(403)
        if self.path not in ('/update/check','/update/stable','/update/beta','/update/rollback','/update/restart','/update/quit'):
            return self.send_error(404)
        action=self.path.split('/')[-1]
        m=self.server.manager
        if action in ('restart','quit'):
            with m.lock:
                if m.busy:return self.send_error(409)
                self.server.exitcode=42 if action=='restart' else 0
                import threading
                threading.Thread(target=self.server.shutdown,daemon=True).start()
        else:m.action(action)
        self.send_response(204)
        self.end_headers()
    def do_GET(self):
        host='127.0.0.1:'+str(self.server.server_port)
        if self.headers.get('Host')!=host or self.headers.get('Sec-Fetch-Site')=='cross-site':return self.send_error(403)
        if self.path=='/update' and self.local_action():
            code,data,status=200,json.dumps(self.server.manager.status()).encode(),'ok'
            mime='application/json'
        elif self.path.startswith('/tiles/') and self.headers.get('X-Scanner')=='1':
            try:data=tiles.snapshot(self.path)
            except ValueError:return self.send_error(400)
            code,status,mime=200,'ok','application/json'
        elif self.path.startswith(('/universe/','/markets/','/catalog/','/depth/','/live/','/quotes/','/channels/','/radar/','/history/')) and self.headers.get('X-Scanner')=='1':
            try:
                if self.path.startswith('/universe/'):result=universe(self.path)
                elif self.path.startswith('/markets/'):result=markets.read(self.path)
                elif self.path.startswith('/catalog/'):result=live.catalog.read(self.path)
                elif self.path.startswith('/radar/'):result=live.radar(self.path,backup=True)
                elif self.path.startswith('/history/'):result=live.read_history(self.path)
                elif self.path.startswith('/channels/'):result=live.channels(self.path)
                elif self.path.startswith('/quotes/'):result=live.quote_snapshot(self.path)
                elif self.path.startswith('/live/'):result=live.handle(self.path,backup=self.headers.get('X-Book-Reserve')=='1')
                else:result=depth.handle(self.path,lambda:req.build_opener(Fixed))
                if self.path.startswith(('/depth/','/live/')):live.record_selected(self.path,result)
            except (OSError,live.sqlite3.Error):
                result={'error':'Не удалось открыть локальную историю'}
            except ImportError:
                result={'error':'Не установлен модуль WebSocket. Запусти Start.cmd или выбери REST.'}
            except (ValueError,ArithmeticError) as e:
                result={'error':str(e)}
            code,data,status=200,json.dumps(result,default=str).encode(),'ok'
            mime='application/json'
        elif self.path=='/':
            code,data,status=200,(base/'Scanner.html').read_bytes(),'ok'
            mime='text/html; charset=utf-8'
        elif self.path.startswith(('/read/','/meta/')) and self.headers.get('X-Scanner')=='1':
            code,data,status=load(unquote(self.path[6:]),self.path.startswith('/meta/'))
            mime='application/json'
        else:return self.send_error(404)
        self.send_response(code)
        for k,v in {'Cache-Control':'no-store','Content-Type':mime,'Content-Length':str(len(data)),'X-Result':status,'X-Content-Type-Options':'nosniff','X-Frame-Options':'DENY'}.items():self.send_header(k,v)
        self.end_headers()
        try:self.wfile.write(data)
        except OSError:pass
class Server(ThreadingHTTPServer):
    request_queue_size=64
if __name__=='__main__':
    for port in (18763,18764,0):
        try:server=Server(('127.0.0.1',port),Viewer);break
        except OSError:
            if not port:raise
    address='http://127.0.0.1:'+str(server.server_port)+'/'
    print(address,flush=True)
    if '--test' not in sys.argv:webbrowser.open(address)
    try:server.serve_forever()
    except KeyboardInterrupt:pass
    finally:server.server_close()
