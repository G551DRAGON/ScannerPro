"""One subscription per venue and instrument, shared by local browser tabs."""
import asyncio,threading,time,re,random,logging
from decimal import Decimal as D
from depth import Lot,dec,need,verify,calculate

IDS=dict(zip('binance bitget bybit okx gate bingx mexc kucoin htx crypto deribit whitebit weex phemex hyperliquid dydx bitunix'.split(),
             'binanceusdm bitget bybit okx gate bingx mexc kucoinfutures htx cryptocom deribit whitebit weex phemex hyperliquid dydx bitunix'.split()))
TYPES={'binance':'linear','bitget':'swap','bybit':'linear','gate':'swap','okx':'swap'}
def now():return time.time_ns()//1000000

def market_info(id,ex,base):
    import ccxt
    candidates=[m for m in ex.markets.values() if m['base']==base and m['swap'] and m['linear']
                and m['active'] is not False and m['quote'] in ('USDT','USDC','USD') and m['settle']==m['quote']]
    need(candidates,'Нет линейного контракта')
    m=min(candidates,key=lambda x:('USDT','USDC','USD').index(x['quote']))
    info=m['limits']
    # Some venues publish base quantities even though they also specify a contract denomination.
    factor=dec(m['contractSize']) if id in ('gate','okx','kucoin','htx','mexc') else D(1)
    step=m['precision']['amount']
    need(step is not None,'Нет шага количества')
    if ex.precisionMode==ccxt.DECIMAL_PLACES:step=D(1).scaleb(-int(step))
    else:need(ex.precisionMode==ccxt.TICK_SIZE,'Неизвестный шаг')
    high=(info.get('market') or {}).get('max') or info['amount']['max'] or '1e30'
    lot=Lot(dec(step)*factor,dec(info['amount']['min'] or step)*factor,dec(info['cost']['min'] or 0),factor,dec(high)*factor)
    return m['symbol'],m['quote'],lot

def normalize(id,quote,lot,ts,bids,asks):
    received=now()
    def side(rows,sign):
        result=[]
        for r in rows[:100]:
            p,q=dec(r[0]),dec(r[1])*lot.mult
            need(p>0 and q>0 and (not result or sign*(p-result[-1][0])>0),'Нарушен порядок уровней')
            result.append((p,q))
        need(result,'Нет уровней')
        return result
    b,a=side(bids,-1),side(asks,1)
    need(b[0][0]<a[0][0],'Пересечённый стакан')
    return dict(id=id,quote=quote,ts=int(ts or received),localTime=not ts,bids=b,asks=a)

async def bitunix(s,emit):
    import aiohttp
    async with aiohttp.ClientSession(trust_env=True,timeout=aiohttp.ClientTimeout(total=30)) as session:
        async with session.get('https://fapi.bitunix.com/api/v1/futures/market/trading_pairs',params={'symbols':s}) as res:
            res.raise_for_status()
            m=next((x for x in (await res.json())['data'] if x['symbol']==s and x['symbolStatus']=='OPEN'),None)
            need(m,'Нет контракта')
            lot=Lot(D(1).scaleb(-int(m['basePrecision'])),dec(m['minTradeVolume']),maximum=dec(m['maxMarketOrderVolume']))
        async with session.ws_connect('wss://fapi.bitunix.com/public/') as ws:
            await ws.send_json({'op':'subscribe','args':[{'symbol':s,'ch':'depth_book15'}]})
            last=ping=time.monotonic()
            while True:
                if time.monotonic()-ping>=8:
                    await ws.send_json({'op':'ping','ping':int(time.time())})
                    ping=time.monotonic()
                if time.monotonic()-last>22:raise asyncio.TimeoutError()
                msg=await ws.receive(timeout=4)
                if msg.type!=aiohttp.WSMsgType.TEXT:raise ConnectionError()
                j=msg.json()
                if j.get('symbol')==s and j.get('ch')=='depth_book15':
                    v=j['data']
                    emit(normalize('bitunix','USDT',lot,j['ts'],v['b'],v['a']),lot)
                    last=time.monotonic()

async def stream(id,s,emit):
    if id=='bitunix':return await bitunix(s,emit)
    import ccxt.pro as pro
    opts={'fetchMarkets':{'types':[TYPES[id]]}} if id in TYPES else {}
    ex=getattr(pro,IDS[id])({'aiohttp_trust_env':True,'timeout':35000,'options':opts})
    ex.has['fetchCurrencies']=False
    try:
        await asyncio.wait_for(ex.load_markets(),70)
        symbol,quote,lot=market_info(id,ex,s[:-4])
        first=True
        while True:
            ob=await asyncio.wait_for(ex.watch_order_book(symbol),40 if first else 20)
            first=False
            need(ob['symbol']==symbol,'Чужой инструмент')
            emit(normalize(id,quote,lot,ob.get('timestamp'),ob['bids'],ob['asks']),lot)
    finally:
        await ex.close()

def reason(e):
    if isinstance(e,ValueError):return str(e)[:60]
    if isinstance(e,asyncio.TimeoutError):return 'Тайм-аут'
    for status in ('403','429','451'):
        if status in str(e):return 'HTTP '+status
    return type(e).__name__

class Hub:
    def __init__(self):
        self.lock=threading.Lock()
        self.until={}
        self.data={}
        self.loop=None
    def read(self,s,ids):
        with self.lock:
            if not self.loop:
                self.loop=asyncio.SelectorEventLoop()
                threading.Thread(target=self.loop.run_until_complete,args=(self.manage(),),daemon=True).start()
            for id in ids:
                k=s,id
                if k in self.until or len(self.until)<51:self.until[k]=time.monotonic()+7
            return {i:self.data.get((s,i),('Подключение',None,None)) for i in ids}
    async def manage(self):
        jobs={}
        while True:
            with self.lock:
                for k,t in list(self.until.items()):
                    if t<time.monotonic():
                        del self.until[k]
                        self.data.pop(k,None)
                        if k in jobs:jobs.pop(k).cancel()
                    elif k not in jobs:jobs[k]=asyncio.create_task(self.run(k))
            await asyncio.sleep(.2)
    async def connect(self,id,s,emit):
        await stream(id,s,emit)
    async def run(self,k):
        s,id=k
        fails=0
        def put(note,book=None,lot=None):
            with self.lock:
                if k in self.until:self.data[k]=note,book,lot
        def emit(book,lot):
            nonlocal fails
            need(-1000<=now()-book['ts']<=5000,'Устаревший поток')
            fails=0
            put('WS',book,lot)
        while True:
            try:
                put('Подключение')
                await self.connect(id,s,emit)
                raise ConnectionError()
            except asyncio.CancelledError:raise
            except Exception as e:
                fails+=1
                msg=reason(e)
                wait=60 if msg.startswith(('HTTP','Нет ')) else min(60,2**min(fails,6))
                logging.info('%s %s %s',id,s,str(e)[:160])
                put(msg+' · повтор через '+str(wait)+' с')
                await asyncio.sleep(wait+random.random())
hub=Hub()

def handle(path):
    _,_,s,a,b,mode,size,fa,fb,venues=path.split('/')
    ids=set(venues.split(','))
    need(re.fullmatch('[A-Z0-9]{1,28}USDT',s) and a!=b and {a,b}<=ids<=IDS.keys(),'Проверь биржи и тикер')
    need(mode in ('usdt','base') and all(re.fullmatch(r'[0-9]{1,12}(?:\.[0-9]{1,12})?',x) for x in [size,fa,fb]),'Проверь параметры')
    size,fa,fb=map(dec,[size,fa,fb])
    need(size>0 and 0<=fa<=5 and 0<=fb<=5,'Проверь объём и комиссии')
    import ccxt.pro
    rows=hub.read(s,ids)
    t=now()
    out={'symbol':s,'feeds':{},'time':t}
    fresh={}
    for i,(status,book,lot) in rows.items():
        cell={'status':status}
        if book:
            if -1000<=t-book['ts']<=5000:
                fresh[i]=book
                cell.update(ts=book['ts'],bid=book['bids'][0][0],ask=book['asks'][0][0],quote=book['quote'],localTime=book['localTime'])
            else:cell['status']='Нет свежих данных'
        out['feeds'][i]=cell
    try:
        need(a in fresh and b in fresh,'Ожидание двух свежих стаканов')
        x,y=fresh[a],fresh[b]
        out['books']=[x,y]
        verify(x,y,t)
        need(x['quote']==y['quote'],'Разные валюты котировки. Расчёт отключён')
        out['calc']=calculate(x,y,rows[a][2],rows[b][2],size,mode,fa,fb)
    except ValueError as e:out['error']=str(e)
    return out

# Separate from depth: a last trade must never substitute for a book.
TICKERS={
    'gate':'wss://fx-ws.gateio.ws/v4/ws/usdt',
    'bingx':'wss://open-api-swap.bingx.com/swap-market',
    'bybit':'wss://stream.bybit.com/v5/public/linear',
    'okx':'wss://ws.okx.com:8443/ws/v5/public',
    'bitget':'wss://ws.bitget.com/v2/ws/public',
    'binance':'wss://fstream.binance.com/market/ws/'
}
def subscription(id,s):
    if id=='gate':return dict(time=int(time.time()),channel='futures.tickers',event='subscribe',payload=[s[:-4]+'_USDT'])
    if id=='bingx':return dict(id='scanner',reqType='sub',dataType=s[:-4]+'-USDT@ticker')
    if id=='bybit':return dict(op='subscribe',args=['tickers.'+s])
    if id=='okx':return dict(op='subscribe',args=[dict(channel='tickers',instId=s[:-4]+'-USDT-SWAP')])
    if id=='bitget':return dict(op='subscribe',args=[dict(channel='ticker',instType='USDT-FUTURES',instId=s)])

def ticker_value(id,s,j):
    base=s[:-4]
    if id=='gate' and j.get('channel')=='futures.tickers' and j.get('event')=='update':
        for row in j['result']:
            if row['contract']==base+'_USDT':return row['last'],j['time_ms']
    if id=='bingx' and j.get('dataType')==base+'-USDT@ticker' and j.get('data') and j['data'].get('s')==base+'-USDT':
        return j['data']['c'],j['data']['E']
    if id=='bybit' and j.get('topic')=='tickers.'+s and j.get('data',{}).get('lastPrice'):
        return j['data']['lastPrice'],j['ts']
    if id=='binance' and j.get('s')==s and j.get('e')=='aggTrade':return j['p'],j['T']
    if id in ('okx','bitget') and j.get('data') and j.get('arg',{}).get('instId')==(base+'-USDT-SWAP' if id=='okx' else s):
        row=j['data'][0]
        return row['last' if id=='okx' else 'lastPr'],row.get('ts') or j['ts']

async def ticker_stream(id,s,emit):
    import aiohttp,json,zlib
    url=TICKERS[id]+(s.lower()+'@aggTrade' if id=='binance' else '')
    async with aiohttp.ClientSession(trust_env=True,timeout=aiohttp.ClientTimeout(total=None,sock_connect=15)) as session:
        async with session.ws_connect(url,heartbeat=15,max_msg_size=262144) as ws:
            sub=subscription(id,s)
            if sub:await ws.send_json(sub)
            last=time.monotonic()
            stamp=0
            while True:
                msg=await ws.receive(timeout=20)
                if time.monotonic()-last>25:raise asyncio.TimeoutError()
                if msg.type==aiohttp.WSMsgType.BINARY:
                    raw=zlib.decompressobj(31).decompress(msg.data,262144).decode()
                elif msg.type==aiohttp.WSMsgType.TEXT:raw=msg.data
                else:raise ConnectionError()
                if raw=='Ping':
                    await ws.send_str('Pong')
                    continue
                if raw=='pong':continue
                tick=ticker_value(id,s,json.loads(raw))
                if not tick:continue
                value,ts=dec(tick[0]),int(tick[1])
                if value<=0 or ts<stamp or not -1000<=now()-ts<5000:continue
                stamp=ts
                last=time.monotonic()
                emit(dict(ts=ts,price=value),None)

class QuoteHub(Hub):
    async def connect(self,id,s,emit):
        await ticker_stream(id,s,emit)
quotes=QuoteHub()

def quote_snapshot(path):
    _,_,s,venues=path.split('/')
    ids=set(venues.split(','))
    need(re.fullmatch('[A-Z0-9]{1,28}USDT',s) and ids<=TICKERS.keys(),'Неверная подписка')
    rows=quotes.read(s,ids)
    return {i:q for i,(_,q,_) in rows.items() if q and -1000<=now()-q['ts']<5000}
