"""One subscription per venue and instrument, shared by local browser tabs."""
import asyncio,threading,time,re,random,logging
from decimal import Decimal as D
from depth import Lot,dec,need,verify,calculate

IDS=dict(zip('binance bitget bybit okx gate bingx mexc kucoin htx crypto deribit whitebit weex phemex hyperliquid dydx bitunix'.split(),
             'binanceusdm bitget bybit okx gate bingx mexc kucoinfutures htx cryptocom deribit whitebit weex phemex hyperliquid dydx bitunix'.split()))
IDS.update({i:i for i in ('blofin','bitrue','bitfinex','xt','poloniex')})
TYPES={'bitrue':'linear','binance':'linear','bitget':'swap','bybit':'linear','gate':'swap','okx':'swap'}
def now():return time.time_ns()//1000000

def market_info(id,ex,base):
    import ccxt
    candidates=[m for m in ex.markets.values() if m['base']==base and m['swap'] and m['linear']
                and m['active'] is not False and m['quote'] in ('USDT','USDC','USD') and m['settle']==m['quote']]
    need(candidates,'Нет линейного контракта')
    m=min(candidates,key=lambda x:('USDT','USDC','USD').index(x['quote']))
    info=m['limits']
    # Some venues publish base quantities even though they also specify a contract denomination.
    factor=dec(m['contractSize']) if id in ('gate','okx','kucoin','htx','mexc','blofin','bitrue','bitfinex','xt','poloniex') else D(1)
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

def decode_frame(data):
    """Text JSON and bounded binary frames: gzip, zlib, or raw DEFLATE."""
    import zlib
    limit=262144
    if len(data)>limit:raise ValueError('Кадр больше лимита')
    if data.lstrip().startswith((b'{',b'[',b'Ping',b'ping',b'pong')):return data.decode()
    for mode in (47,-15):
        try:
            d=zlib.decompressobj(mode)
            raw=d.decompress(data,limit+1)
            if len(raw)>limit:raise ValueError('Кадр больше лимита')
            if d.eof and not d.unused_data:return raw.decode()
        except (UnicodeDecodeError,zlib.error):continue
    raise ValueError('Неизвестный формат WS')

def retry_seconds(msg,fails,quotes_only):
    if msg.startswith('HTTP 5'):return min(60,5*2**min(4,fails-1))
    if msg.startswith(('HTTP','Нет ')):return 60
    return min(15 if quotes_only else 60,2**min(fails,6))

def reason(e):
    if isinstance(e,ValueError):return str(e)[:60]
    if isinstance(e,asyncio.TimeoutError):return 'Тайм-аут'
    if getattr(e,'status',None):return 'HTTP '+str(e.status)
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
                wait=retry_seconds(msg,fails,isinstance(self,QuoteHub))
                logging.info('%s %s %s',id,s,str(e)[:160])
                put(msg+' · повтор через '+str(wait)+' с')
                await asyncio.sleep(wait+random.random())
hub=Hub()

def handle(path,backup=False):
    _,_,s,a,b,mode,size,fa,fb,venues=path.split('/')
    ids=set(venues.split(','))
    need(re.fullmatch('[A-Z0-9]{1,28}USDT',s) and a!=b and {a,b}<=ids<=IDS.keys(),'Проверь биржи и тикер')
    need(mode in ('usdt','base') and all(re.fullmatch(r'[0-9]{1,12}(?:\.[0-9]{1,12})?',x) for x in [size,fa,fb]),'Проверь параметры')
    size,fa,fb=map(dec,[size,fa,fb])
    need(size>0 and 0<=fa<=5 and 0<=fb<=5,'Проверь объём и комиссии')
    import ccxt.pro
    rows=hub.read(s,ids)
    if backup:rows=reserve.merge(s,rows)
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
# Lightweight public streams, with no REST market discovery on startup.
TICKERS.update({
    'bitunix':'wss://fapi.bitunix.com/public/',
    'whitebit':'wss://api.whitebit.com/ws',
    'htx':'wss://api.hbdm.com/linear-swap-ws',
    'phemex':'wss://ws.phemex.com',
    'kucoin':'wss://x-push-futures.kucoin.com',
    'weex':'wss://ws-contract.weex.com/v3/ws/public',
    'deribit':'wss://www.deribit.com/ws/api/v2',
    'crypto':'wss://stream.crypto.com/exchange/v1/market',
    'dydx':'wss://indexer.dydx.trade/v4/ws',
    'hyperliquid':'wss://api.hyperliquid.xyz/ws'
})

def kucoin_code(base):
    return ('XBT' if base=='BTC' else base)+'USDTM'

def hyper_code(base):
    return 'k'+base if base in ('FLOKI','PEPE','SHIB','BONK') else base

def fast_subscription(id,s):
    base=s[:-4]
    if id=='dydx':return dict(type='subscribe',channel='v4_markets')
    if id=='htx':return {'sub':'market.'+base+'-USDT.detail','id':'1'}
    if id=='bitunix':return dict(op='subscribe',args=[dict(symbol=s,ch='ticker')])
    if id=='crypto':return dict(id=1,method='subscribe',params={'channels':['ticker.'+base+'USD-PERP']})
    if id=='whitebit':return dict(id=1,method='trades_subscribe',params=[base+'_PERP'])
    if id=='weex':return dict(method='SUBSCRIBE',params=[s+'@trade',s+'@ticker'],id=1)
    if id=='phemex':return dict(id=1,method='trade_p.subscribe',params=[s])
    if id=='deribit':return dict(jsonrpc='2.0',id=1,method='public/subscribe',params={'channels':['ticker.'+base+'-PERPETUAL.100ms']})
    if id=='kucoin':return dict(id='1',action='SUBSCRIBE',channel='trade',tradeType='FUTURES',symbol=kucoin_code(base))
    if id=='hyperliquid':return dict(method='subscribe',subscription={'type':'bbo','coin':hyper_code(base)})

def fast_value(id,s,j):
    base=s[:-4]
    if id=='dydx' and j.get('channel')=='v4_markets':
        from datetime import datetime
        row=j.get('contents',{}).get('oraclePrices',{}).get(base+'-USD')
        if row and row.get('effectiveAt'):
            return row['oraclePrice'],int(datetime.fromisoformat(row['effectiveAt']).timestamp()*1000)
    if id=='htx' and j.get('ch')=='market.'+base+'-USDT.detail':
        return j['tick']['close'],j['ts']
    if id=='bitunix' and j.get('ch')=='ticker' and j.get('symbol')==s and j['data']['s']==s:
        return j['data']['la'],j['ts']
    if id=='whitebit' and j.get('method')=='trades_update' and j['params'][0]==base+'_PERP' and j['params'][1]:
        t=max(j['params'][1],key=lambda t:dec(t['time']))
        return t['price'],int(dec(t['time'])*1000)
    if id=='weex' and j.get('s')==s and j.get('e')=='ticker' and j.get('d'):
        t=j['d'][0]
        if t.get('C') and t.get('c'):return t['c'],min(int(t['C']),int(j['E']))
    if id=='weex' and j.get('s')==s and j.get('e') in ('trade','tradeSnapshot') and j.get('d'):
        t=max(j['d'],key=lambda t:int(t['T']))
        return t['p'],t['T']
    if id=='phemex' and j.get('symbol')==s and j.get('trades_p'):
        t=max(j['trades_p'],key=lambda t:int(t[0]))
        return t[2],int(t[0])//1000000
    if id=='crypto' and isinstance(j.get('result'),dict):
        r=j['result']
        if r.get('channel')=='ticker' and r.get('instrument_name')==base+'USD-PERP' and r.get('data'):
            t=r['data'][0]
            if t['i']==base+'USD-PERP':return t['a'],t['t']
    if id=='deribit' and j.get('method')=='subscription':
        t=j['params']['data']
        if t.get('instrument_name')==base+'-PERPETUAL':return t['last_price'],t['timestamp']
    if id=='kucoin' and j.get('T')=='trade.FUTURES' and j['d'].get('s')==kucoin_code(base):
        return j['d']['p'],int(j['d']['M'])//1000000
    if id=='hyperliquid' and j.get('channel')=='bbo':
        t=j['data']
        if t['coin']!=hyper_code(base) or not all(t['bbo']):return
        bid,ask=[dec(x['px']) for x in t['bbo']]
        if 0<bid<ask:return (bid+ask)/(2000 if t['coin']!=base else 2),t['time']

def subscription(id,s):
    if id=='gate':return dict(time=int(time.time()),channel='futures.tickers',event='subscribe',payload=[s[:-4]+'_USDT'])
    if id=='bingx':return dict(id='scanner',reqType='sub',dataType=s[:-4]+'-USDT@ticker')
    if id=='bybit':return dict(op='subscribe',args=['tickers.'+s])
    if id=='okx':return dict(op='subscribe',args=[dict(channel='tickers',instId=s[:-4]+'-USDT-SWAP')])
    if id=='bitget':return dict(op='subscribe',args=[dict(channel='ticker',instType='USDT-FUTURES',instId=s)])

    return fast_subscription(id,s)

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

    return fast_value(id,s,j)

async def ticker_stream(id,s,emit):
    import aiohttp,json
    url=TICKERS[id]+(s.lower()+'@aggTrade' if id=='binance' else '')
    async with aiohttp.ClientSession(trust_env=True,timeout=aiohttp.ClientTimeout(total=None,connect=10,sock_connect=10)) as session:
        async with session.ws_connect(url,heartbeat=15,max_msg_size=262144) as ws:
            sub=subscription(id,s)
            if id=="crypto":await asyncio.sleep(1)
            if sub:await ws.send_json(sub)
            last=time.monotonic()
            stamp=0
            next_ping=last+8
            while True:
                if time.monotonic()>=next_ping:
                    if id=='bitunix':await ws.send_json(dict(op='ping',ping=int(time.time())))
                    elif id=='kucoin':await ws.send_json(dict(id=str(now()),type='ping'))
                    elif id=='phemex':await ws.send_json(dict(id=2,method='server.ping',params=[]))
                    elif id=='whitebit':await ws.send_json(dict(id=2,method='ping',params=[]))
                    elif id in ('okx','bitget'):await ws.send_str('ping')
                    elif id=='bybit':await ws.send_json(dict(op='ping'))
                    next_ping=time.monotonic()+8
                if time.monotonic()-last>25:raise asyncio.TimeoutError()
                try:msg=await ws.receive(timeout=8)
                except asyncio.TimeoutError:continue
                if time.monotonic()-last>25:raise asyncio.TimeoutError()
                if msg.type==aiohttp.WSMsgType.BINARY:
                    raw=decode_frame(msg.data)
                elif msg.type==aiohttp.WSMsgType.TEXT:raw=msg.data
                else:raise ConnectionError()
                if raw=='Ping':
                    await ws.send_str('Pong')
                    continue
                if raw=='pong':continue
                if raw=='ping':
                    await ws.send_str('pong')
                    continue
                j=json.loads(raw)
                if not isinstance(j,dict):continue
                if id=='htx' and 'ping' in j:
                    await ws.send_json(dict(pong=j['ping']))
                    continue
                if id=='crypto' and j.get('method')=='public/heartbeat':
                    await ws.send_json(dict(id=j['id'],method='public/respond-heartbeat'))
                    continue
                if j.get('error') or j.get('event')=='error' or j.get('status')=='error':
                    raise ValueError('Ошибка подписки')
                tick=ticker_value(id,s,j)
                if not tick:continue
                value,ts=dec(tick[0]),int(tick[1])
                if value<=0 or ts<stamp or not -1000<=now()-ts<5000:continue
                stamp=ts
                last=time.monotonic()
                emit(dict(ts=ts,price=value),None)

# Only USDT linear swaps with matching last-trade semantics are eligible.
EXTRA={'blofin','bitrue','bitfinex','xt','poloniex','kucoin','mexc','htx','whitebit','weex','phemex'}
async def trade_stream(id,s,emit):
    import ccxt.pro as pro
    opts={'fetchMarkets':{'types':[TYPES[id]]}} if id in TYPES else {}
    ex=getattr(pro,IDS[id])({'aiohttp_trust_env':True,'timeout':12000,'newUpdates':True,'options':opts})
    ex.has['fetchCurrencies']=False
    try:
        await asyncio.wait_for(ex.load_markets(),25)
        symbol=s[:-4]+'/USDT:USDT'
        m=ex.markets.get(symbol)
        need(m and m['swap'] and m['linear'] and m['active'] is not False,'Нет контракта')
        stamp=0
        while True:
            trades=await asyncio.wait_for(ex.watch_trades(symbol),45)
            for x in reversed(trades):
                if x.get('symbol')!=symbol or not x.get('timestamp'):continue
                ts=int(x['timestamp'])
                if ts<stamp or not -1000<=now()-ts<5000:continue
                price=dec(x['price'])
                if price>0:
                    emit(dict(ts=ts,price=price),None)
                    stamp=ts
                    break
    finally:
        await ex.close()

def channels(path):
    _,_,asset,venues=path.split('/')
    ids=set(venues.split(','))
    need(re.fullmatch('[A-Z0-9]{1,28}USDT',asset) and ids<=(TICKERS.keys()|EXTRA),'Неверная подписка')
    result={}
    for i,(status,q,_) in quotes.read(asset,ids).items():
        result[i]=dict(status=status)
        if q:
            age=now()-q['ts']
            if -1000<=age<5000:result[i].update(q)
            else:result[i]['status']='Расхождение часов' if age<0 else 'Нет цены · '+str(age//1000)+' с'
        elif status=='WS':result[i]['status']='Ожидание цены'
    return result

class QuoteHub(Hub):
    async def connect(self,id,s,emit):
        if id in EXTRA and id not in TICKERS:return await trade_stream(id,s,emit)
        factor=1000 if s=='FLOKIUSDT' and id in ('binance','bybit','bitunix') else 1
        wire='1000'+s if factor==1000 else s
        def receive(q,_):
            emit(dict(ts=q['ts'],price=q['price']/factor),None)
        await ticker_stream(id,wire,receive)
quotes=QuoteHub()

def quote_snapshot(path):
    _,_,s,venues=path.split('/')
    ids=set(venues.split(','))
    need(re.fullmatch('[A-Z0-9]{1,28}USDT',s) and ids<=TICKERS.keys(),'Неверная подписка')
    rows=quotes.read(s,ids)
    return {i:q for i,(_,q,_) in rows.items() if q and -1000<=now()-q['ts']<5000}

from depth import curves,assess
from pathlib import Path
import sqlite3,os,contextlib

class History:
    def __init__(self,path):
        self.path=path
        self.lock=threading.Lock()
        self.seen={}
        self.last_clean=0
        self.ready=False
    @contextlib.contextmanager
    def open(self):
        self.path.parent.mkdir(parents=True,exist_ok=True)
        with contextlib.closing(sqlite3.connect(self.path,timeout=.5)) as db:
            if not self.ready:
                db.execute('PRAGMA journal_mode=WAL')
                db.execute('CREATE TABLE IF NOT EXISTS samples (k TEXT, slot INTEGER, ts INTEGER, entry REAL, close REAL, qty TEXT, PRIMARY KEY(k,slot))')
                db.execute('CREATE INDEX IF NOT EXISTS sample_time ON samples(ts)')
                self.ready=True
            with db:yield db
    def record(self,rows,t):
        with self.lock:
            batch=[(k,ts//60000,ts,float(c['entry']),float(c['close']),str(c['qty'])) for k,ts,c in rows
                   if self.seen.get(k,-1)<ts//60000 and -1000<=t-ts<=5000]
            if not batch:return
            with self.open() as db:
                db.executemany('INSERT OR IGNORE INTO samples VALUES(?,?,?,?,?,?)',batch)
                if t-self.last_clean>=3600000:
                    db.execute('DELETE FROM samples WHERE ts<?',(t-7*86400000,))
                    db.execute('DELETE FROM samples WHERE ts < (SELECT ts FROM samples ORDER BY ts DESC LIMIT 1 OFFSET 500000)')
                    self.last_clean=t
                    self.seen.clear()
            for k,slot,*_ in batch:self.seen[k]=slot
    def fetch(self,k,t,h):
        with self.lock,self.open() as db:
            return [dict(t=ts,entry=e,close=c,q=q) for ts,e,c,q in db.execute(
                'SELECT ts,entry,close,qty FROM samples WHERE k=? AND ts BETWEEN ? AND ? ORDER BY ts',
                (k,t-h*3600000,t+1000))]

archive=History(Path(os.environ.get('LOCALAPPDATA') or Path.home())/'ScannerPro'/'spreads.sqlite3')
def history_key(s,a,b,unit,mode,size):
    return '|'.join((s,a,b,unit,mode,str(dec(size).normalize())))
def read_history(path):
    _,_,s,a,b,unit,mode,size,h=path.split('/')
    need(a in IDS and b in IDS and unit in ('USDT','USD','USDC') and mode in ('base','usdt')
         and re.fullmatch('[A-Z0-9]{1,28}USDT',s) and re.fullmatch(r'[0-9]{1,12}(?:\.[0-9]{1,12})?',size)
         and h in ('1','12','24','168'),'Параметры истории')
    return {'points':archive.fetch(history_key(s,a,b,unit,mode,size),now(),int(h))}

def record_selected(path,result):
    if not result.get('calc'):return
    s,a,b,mode,size=path.split('/')[2:7]
    x,y=result['books']
    k=history_key(s,a,b,x.get('quote','USDT'),mode,size)
    try:archive.record([(k,min(x['ts'],y['ts']),result['calc'])],now())
    except (OSError,sqlite3.Error):result['historyError']=True

def radar(path,backup=False):
    _,_,symbols,mode,amount,goal,venues=path.split('/')
    symbols=list(dict.fromkeys(symbols.split(',')))
    fees=dict(item.split(':') for item in venues.split(','))
    need(1<=len(symbols)<=3 and 2<=len(fees)<=len(IDS) and len(symbols)*len(fees)<=22,'До 3 монет и 22 потоков одновременно')
    need(all(re.fullmatch('[A-Z0-9]{1,28}USDT',s) for s in symbols) and set(fees)<=IDS.keys(),'Проверь тикер и площадки')
    need(mode in ('usdt','base') and re.fullmatch(r'[0-9]{1,12}(?:\.[0-9]{1,12})?',amount) and dec(amount)>0,'Проверь размер позиции')
    need(re.fullmatch(r'-?[0-9]{1,2}(?:\.[0-9]{1,6})?',goal) and abs(dec(goal))<=20,'Цель от −20 до +20%')
    need(all(re.fullmatch(r'[0-9]{1,2}(?:\.[0-9]{1,8})?',v) and 0<=dec(v)<=5 for v in fees.values()),'Проверь комиссии')
    fees={i:dec(v) for i,v in fees.items()}
    snap={s:hub.read(s,fees) for s in symbols}
    if backup:snap={s:reserve.merge(s,rows) for s,rows in snap.items()}
    t=now()
    out=dict(time=t,rows=[],feeds=[],excluded={})
    records=[]
    for s,venues in snap.items():
        fresh={}
        for i,(status,book,lot) in venues.items():
            if book:
                if -1000<=t-book['ts']<=5000:fresh[i]=(book,lot,curves(book))
                else:status='Устарел'
            out['feeds'].append(dict(s=s,id=i,status=status))
        for a,(x,la,ca) in fresh.items():
            for b,(y,lb,cb) in fresh.items():
                if a==b:continue
                try:
                    verify(x,y,t)
                    need(x['quote']==y['quote'],'Разные валюты')
                    c=assess(ca,cb,la,lb,fees[a],fees[b],dec(goal),dec(amount),mode)
                except ValueError as ex:
                    msg=str(ex)
                    out['excluded'][msg]=out['excluded'].get(msg,0)+1
                    continue
                ts=min(x['ts'],y['ts'])
                key=history_key(s,a,b,x['quote'],mode,amount)
                records.append((key,ts,c))
                out['rows'].append(dict(s=s,a=a,b=b,unit=x['quote'],ts=ts,local=x.get('localTime') or y.get('localTime'),**c))
    try:archive.record(records,t)
    except (OSError,sqlite3.Error):out['historyError']=True
    return out

# A single bounded sweep across all local tabs. Active WS subscriptions are independent.
class Catalog:
    ids=('bybit','okx','bingx','bitunix')
    def __init__(self):
        from concurrent.futures import ThreadPoolExecutor
        self.pool=ThreadPoolExecutor(max_workers=4)
        self.lock=threading.Lock()
        self.next=0
        self.clients={}
        self.meta={}
        self.cool={}
        self.fail={}
    def get(self,i,url):
        import requests
        if i not in self.clients:self.clients[i]=requests.Session()
        r=self.clients[i].get(url,timeout=(5,12),allow_redirects=False)
        if r.status_code!=200:raise ValueError('HTTP '+str(r.status_code))
        return r.json()
    def book(self,i,s):
        from depth import specification,parse,URLs
        if time.monotonic()<self.cool.get(i,0):return 'Пауза после ошибки'
        try:
            if time.monotonic()>=self.meta.get(i,(0,))[0]:
                url={'bybit':'https://api.bybit.com/v5/market/instruments-info?category=linear&limit=1000',
                     'okx':'https://www.okx.com/api/v5/public/instruments?instType=SWAP',
                     'bitunix':'https://fapi.bitunix.com/api/v1/futures/market/trading_pairs',
                     'bingx':URLs['bingxi']}[i]
                info=self.get(i,url)
                if i=='bybit':
                    from urllib.parse import quote
                    cursor=info['result'].get('nextPageCursor')
                    for _ in range(4):
                        if not cursor:break
                        page=self.get(i,url+'&cursor='+quote(cursor,safe=''))['result']
                        info['result']['list'].extend(page['list'])
                        cursor=page.get('nextPageCursor')
                need(info['result']['list'] if i=='bybit' else info['data'],'Нет спецификаций')
                self.meta[i]=(time.monotonic()+1800,info)
            info=self.meta[i][1]
            if i=='bitunix':
                m=next((m for m in info['data'] if m['symbol']==s and m['symbolStatus']=='OPEN'),None)
                if not m:return 'Нет контракта'
                lot=Lot(D(1).scaleb(-int(m['basePrecision'])),dec(m['minTradeVolume']),maximum=dec(m['maxMarketOrderVolume']))
                start=now()
                d=self.get(i,'https://fapi.bitunix.com/api/v1/futures/market/depth?symbol='+s+'&limit=50')['data']
                # This endpoint has no exchange timestamp. Use request start conservatively.
                x=normalize(i,'USDT',lot,start,d['bids'],d['asks'])
                x['localTime']=True
            else:
                try:lot=specification(i,s,info)
                except ValueError as e:return str(e)
                x=parse(i,s,self.get(i,URLs[i].replace('BTC',s[:-4])),lot)
            self.fail[i]=0
            return x,lot
        except Exception as e:
            msg=reason(e)
            self.fail[i]=self.fail.get(i,0)+1
            self.cool[i]=time.monotonic()+(120 if msg in ('HTTP 429','HTTP 403','HTTP 451') else min(60,2**min(6,self.fail[i])))
            return msg
    def read(self,path):
        _,_,s,venues,amount,band,buffer=path.split('/')
        ids=venues.split(',')
        need(re.fullmatch('[A-Z0-9]{1,28}USDT',s) and 2<=len(ids)==len(set(ids)) and set(ids)<=set(self.ids),'Проверь площадки и тикер')
        need(re.fullmatch(r'[0-9]{1,12}(?:\.[0-9]{1,12})?',amount) and dec(amount)>0 and band in ('5','10','20','50','100') and buffer in ('0','1','2'),'Проверь условия')
        if not self.lock.acquire(False):return dict(wait=True)
        try:
            if self.next>time.monotonic():return dict(wait=True)
            self.next=time.monotonic()+1.2
            jobs={i:self.pool.submit(self.book,i,s) for i in ids}
            return self.compare({i:f.result() for i,f in jobs.items()},dec(amount),int(band),int(buffer))
        finally:self.lock.release()
    @staticmethod
    def compare(data,size,band,buffer):
        t=now()
        feeds={};fresh={};pairs=[]
        for i,v in data.items():
            if isinstance(v,str):feeds[i]=v
            elif -1000<=t-v[0]['ts']<=5000:
                fresh[i]=(v[0],v[1],curves(v[0]))
                feeds[i]='OK*' if v[0].get('localTime') else 'OK'
            else:feeds[i]='Устарел'
        for i,(a,la,ca) in fresh.items():
            for j,(b,lb,cb) in fresh.items():
                if i==j:continue
                try:verify(a,b,t)
                except ValueError:continue
                try:
                    c=assess(ca,cb,la,lb,D(0),D(0),D(0),size,'usdt')
                    cap=c['bands'][band][buffer]
                    ok=cap['ok'] and c['fillPct']>=95
                    msg='' if ok else 'Шаг лота' if c['fillPct']<95 else 'Мало глубины в диапазоне'
                except ValueError as e:ok=False;msg=str(e)
                pairs.append(dict(a=i,b=j,ok=ok,reason=msg,ts=min(a['ts'],b['ts'])))
        return dict(time=t,feeds=feeds,pairs=pairs)
catalog=Catalog()

# Nonblocking public REST reserve shared by radar and individual book views.
class BookReserve:
    def __init__(self):
        from concurrent.futures import ThreadPoolExecutor
        self.lock=threading.Lock()
        self.pool=ThreadPoolExecutor(7,thread_name_prefix='reserve')
        self.data={}
        self.pending=set()
        self.bitunix=Catalog()
    def fetch(self,key):
        import depth,urllib.request
        s,i=key
        delay=1.6
        try:
            if i=='bitunix':
                result=self.bitunix.book(i,s)
                if isinstance(result,str):raise ValueError(result)
                x,lot=result
            else:
                class Fixed(urllib.request.HTTPRedirectHandler):
                    def redirect_request(self,*args):return None
                op=urllib.request.build_opener(Fixed)
                lot=depth.fetch_info(op,i,s)
                x=depth.parse(i,s,depth.download(op,depth.URLs[i].replace('BTC',s[:-4])),lot)
                x.update(quote='USDT',localTime=False)
            need(-1000<=now()-x['ts']<=5000,'Устаревший REST')
            value=('REST',x,lot)
        except Exception as e:
            msg=reason(e)
            delay=90 if msg in ('HTTP 403','HTTP 429','HTTP 451') else 6
            value=(msg,None,None)
        with self.lock:
            self.pending.discard(key)
            if len(self.data)>=80 and key not in self.data:self.data.pop(next(iter(self.data)))
            self.data[key]=(time.monotonic()+delay,value)
    def merge(self,s,rows):
        result=rows.copy()
        with self.lock:
            for i,(status,book,lot) in rows.items():
                if i not in ('binance','bybit','okx','gate','bitget','bingx','bitunix'):continue
                if book and -1000<=now()-book['ts']<=5000:continue
                key=s,i
                until,cached=self.data.get(key,(0,None))
                if cached and cached[1] and -1000<=now()-cached[1]['ts']<=5000:result[i]=cached
                elif cached and not cached[1]:result[i]=(status+' · REST '+cached[0],None,None)
                if time.monotonic()>=until and key not in self.pending and len(self.pending)<21:
                    self.pending.add(key)
                    self.pool.submit(self.fetch,key)
        return result

reserve=BookReserve()
