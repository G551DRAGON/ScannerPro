"""Public USDT perpetual snapshots. All monetary calculations use Decimal."""
from decimal import Decimal as D
from dataclasses import dataclass
from math import lcm
from concurrent.futures import ThreadPoolExecutor
from urllib.request import Request
from urllib.error import HTTPError, URLError
import json,re,time,threading

def dec(v):
    x=D(str(v))
    if not x.is_finite():raise ValueError('Некорректное число')
    return x

def need(ok,msg):
    if not ok: raise ValueError(msg)

@dataclass(frozen=True)
class Lot:
    step:D
    minimum:D
    notional:D=D(0)
    mult:D=D(1)
    maximum:D=D('1e30')
    def __post_init__(self):
        need(self.step>0 and self.mult>0 and self.minimum>=0 and self.maximum>0 and self.notional>=0,'Параметры контракта не определены')

def common(a,b):
    unit=D(1).scaleb(min(a.as_tuple().exponent,b.as_tuple().exponent,0))
    return lcm(int(a/unit),int(b/unit))*unit

def specification(id,s,j):
    base=s[:-4]
    def by(rows,key,value):
        item=next((x for x in rows if x[key]==value),None)
        need(item,'Контракт не найден')
        return item
    if id=='binance':
        info=by(j['symbols'],'symbol',s)
        need(info['status']=='TRADING' and info['contractType']=='PERPETUAL' and info['baseAsset']==base,'Контракт не торгуется')
        filters={i['filterType']:i for i in info['filters']}
        f=filters.get('MARKET_LOT_SIZE') or filters['LOT_SIZE']
        return Lot(dec(f['stepSize']),dec(f['minQty']),dec(filters['MIN_NOTIONAL']['notional']),maximum=dec(f['maxQty']))
    if id=='bitget':
        c=by(j['data'],'symbol',s)
        need(c['symbolStatus']=='normal' and c['symbolType']=='perpetual' and c['baseCoin']==base,'Контракт не торгуется')
        return Lot(dec(c['sizeMultiplier']),dec(c['minTradeNum']),dec(c['minTradeUSDT']),maximum=dec(c['maxMarketOrderQty']))
    if id=='bingx':
        c=by(j['data'],'symbol',base+'-USDT')
        need(str(c['status'])=='1' and c['currency']=='USDT' and c['asset']==base,'Контракт не торгуется')
        return Lot(D(1).scaleb(-int(c['quantityPrecision'])),dec(c['tradeMinQuantity']),dec(c['tradeMinUSDT']))
    if id=='gate':
        need(j['name']==base+'_USDT' and j['type']=='direct' and not j.get('in_delisting'),'Недоступный контракт')
        m=dec(j['quanto_multiplier'])
        need(not j.get('enable_decimal'),'Дробные контракты Gate требуют проверки шага')
        return Lot(m,m*dec(j['order_size_min']),mult=m,maximum=m*dec(j.get('market_order_size_max') or j['order_size_max']))
    if id=='okx':
        c=by(j['data'],'instId',base+'-USDT-SWAP')
        need(c['ctValCcy']==base and c['state']=='live' and c['ctType']=='linear' and dec(c.get('ctMult') or 1)==1,'Проверь множитель OKX')
        m=dec(c['ctVal'])
        return Lot(m*dec(c['lotSz']),m*dec(c['minSz']),mult=m,maximum=m*dec(c.get('maxMktSz') or '1e25'))
    if id=='bybit':
        c=by(j['result']['list'],'symbol',s)
        need(c['status']=='Trading' and c['contractType']=='LinearPerpetual' and c['baseCoin']==base,'Контракт не торгуется')
        f=c['lotSizeFilter']
        return Lot(dec(f['qtyStep']),dec(f['minOrderQty']),dec(f.get('minNotionalValue') or 0),maximum=dec(f['maxMktOrderQty']))
    raise ValueError('Нет спецификации')

def parse(id,s,j,lot):
    if id=='gate': b,a,ts=j['bids'],j['asks'],int(dec(j['update'])*1000)
    elif id=='binance': b,a,ts=j['bids'],j['asks'],int(j['T'])
    elif id=='bybit':
        d=j['result'];need(d['s']==s,'Другой символ');b,a,ts=d['b'],d['a'],int(d['ts'])
    else:
        d=j['data'][0] if id=='okx' else j['data']
        b,a,ts=d['bids'],d['asks'],int(d.get('ts') or d['T'])
    def levels(rows,bids):
        out=[]
        for r in rows:
            p,q=(r['p'],r['s']) if id=='gate' else r[:2]
            price=dec(p);qty=dec(q)*lot.mult
            need(price>0 and qty>0,'Неверный уровень')
            out.append((price,qty))
        need(out and len({p for p,q in out})==len(out),'Пустой стакан или повтор цен')
        return sorted(out,reverse=bids)
    bids,asks=levels(b,True),levels(a,False)
    need(bids[0][0]<asks[0][0],'Пересечённый стакан')
    return dict(id=id,ts=ts,bids=bids,asks=asks)

def fill(levels,q):
    need(q>0,'Объём должен быть положительным')
    left=q;cost=D(0)
    for i,(p,v) in enumerate(levels,1):
        take=min(v,left);cost+=p*take;left-=take
        if left==0:return dict(price=cost/q,value=cost,levels=i)
    raise ValueError('Недостаточная глубина для полного объёма')

def budget_qty(asks,budget):
    left=budget;q=D(0)
    for p,v in asks:
        if p*v>=left:return q+left/p
        left-=p*v;q+=v
    raise ValueError('Заданный номинал превышает глубину покупки')

def verify(a,b,now):
    need(a['id']!=b['id'],'Выбери разные биржи')
    need(all(-1000<=now-x['ts']<=5000 for x in (a,b)),'Снимок устарел или расходятся часы')
    need(abs(a['ts']-b['ts'])<=1500,'Разница времени стаканов больше 1,5 с')

def calculate(a,b,la,lb,size,mode,fa,fb):
    # A short, B long. Exit is the closing basis for the same base quantity.
    step=common(la.step,lb.step)
    target=budget_qty(b['asks'],size) if mode=='usdt' else size
    q=(target//step)*step
    need(q>=max(la.minimum,lb.minimum,step),'Объём меньше общего минимума '+str(max(la.minimum,lb.minimum,step)))
    need(q<=min(la.maximum,lb.maximum),'Превышен размер рыночного ордера')
    cap=min(sum(v for p,v in x[side]) for x in (a,b) for side in ['bids','asks'])
    need(q<=cap,'Недостаточно объёма на четырёх сторонах. Доступно до '+str((cap//step)*step))
    sellA,buyB,buyA,sellB=[fill(x[k],q) for x,k in [(a,'bids'),(b,'asks'),(a,'asks'),(b,'bids')]]
    need(min(sellA['value'],buyA['value'])>=la.notional and min(buyB['value'],sellB['value'])>=lb.notional,'Номинал меньше биржевого минимума')
    def diff(x,y):return (x/y-1)*100
    entry=diff(sellA['value'],buyB['value']);close=diff(buyA['value'],sellB['value'])
    fee_in=(sellA['value']*fa+buyB['value']*fb)/100
    fee_out=(buyA['value']*fa+sellB['value']*fb)/100
    gross=sellA['value']-buyB['value']+sellB['value']-buyA['value']
    return dict(**liquidity(curves(a),curves(b),la,lb,q,size,mode),qty=q,step=step,notional=buyB['value'],entry=entry,close=close,
        bestIn=diff(a['bids'][0][0],b['asks'][0][0]),bestOut=diff(a['asks'][0][0],b['bids'][0][0]),
        sellA=sellA,buyB=buyB,buyA=buyA,sellB=sellB,fee=fee_in+fee_out,
        netIn=entry-fee_in*100/buyB['value'],instant=gross-fee_in-fee_out)

from endpoints import URLs
_cache={};_lock=threading.Lock()
executor=ThreadPoolExecutor(max_workers=8)
def download(opener,url):
    headers={'Accept':'application/json','User-Agent':'ScannerPro/2'}
    if 'gateio.ws' in url:headers['X-Gate-Size-Decimal']='1'
    with opener.open(Request(url,headers=headers),timeout=12) as r:
        return json.loads(r.read(6000000),parse_float=D)
def fetch_info(opener,id,s):
    url=URLs[id+'i'].replace('BTC',s[:-4])
    with _lock:old=_cache.get(url)
    if old and time.monotonic()-old[0]<900:j=old[1]
    else:
        j=download(opener,url)
        with _lock:
            if len(_cache)>256:_cache.clear()
            _cache[url]=(time.monotonic(),j)
    return specification(id,s,j)
def safe(f,*args):
    try:return f(*args)
    except HTTPError as e:raise ValueError('HTTP '+str(e.code))
    except (TimeoutError,URLError,OSError):raise ValueError('Сеть или тайм-аут')
    except (KeyError,TypeError,IndexError,ArithmeticError):raise ValueError('Нет корректных данных API')
    except ValueError as e:raise ValueError(str(e)[:110])
def handle(path,make_opener):
    _,_,s,a,b,mode,size,fa,fb=path.split('/')
    need(re.fullmatch('[A-Z0-9]{1,28}USDT',s) and a!=b and a in URLs and b in URLs and a+'i' in URLs and b+'i' in URLs,'Неподдерживаемая пара')
    need(mode in ('usdt','base') and all(re.fullmatch(r'[0-9]{1,12}(?:\.[0-9]{1,12})?',x) for x in [size,fa,fb]),'Проверь объём и комиссии')
    size,fa,fb=map(dec,[size,fa,fb])
    need(size>0 and 0<=fa<=5 and 0<=fb<=5,'Проверь объём и комиссии')
    def parallel(fn):
        calls={id:executor.submit(safe,fn,make_opener(),id,s) for id in (a,b)}
        out={}
        for id,f in calls.items():
            try:out[id]=f.result()
            except ValueError as e:raise ValueError(id+': '+str(e))
        return out
    lots=parallel(fetch_info)
    books=parallel(lambda op,id,s:parse(id,s,download(op,URLs[id].replace('BTC',s[:-4])),lots[id]))
    x,y=books[a],books[b];now=int(time.time()*1000)
    result={'books':[x,y],'time':now,'symbol':s}
    try:
        verify(x,y,now)
        result['calc']=calculate(x,y,lots[a],lots[b],size,mode,fa,fb)
    except ValueError as e:result['error']=str(e)
    return result

# Prepared cumulative depth avoids scanning the same levels for each venue pair.
from bisect import bisect_left

class Curve:
    def __init__(self,levels):
        self.bands={};self.p=[];self.q=[D(0)];self.v=[D(0)]
        for p,q in levels:
            self.p.append(p)
            self.q.append(self.q[-1]+q)
            self.v.append(self.v[-1]+p*q)
    def value(self,q):
        if q==0:return D(0)
        i=bisect_left(self.q,q)
        need(i<len(self.q),'Недостаточная глубина')
        return self.v[i-1]+(q-self.q[i-1])*self.p[i-1]
    def quantity(self,budget):
        i=bisect_left(self.v,budget)
        need(i<len(self.v),'Мало заявок на покупку B')
        return self.q[i-1]+(budget-self.v[i-1])/self.p[i-1]

def curves(book):
    return Curve(book['bids']),Curve(book['asks'])

def assess(a,b,la,lb,fa,fb,goal,size,mode):
    # A short, B long. Hold B fixed, scale A asks to the target best-price basis.
    sa,ba=a;sb,bb=b
    step=common(la.step,lb.step)
    cap=min(la.maximum,lb.maximum,sa.q[-1],ba.q[-1],sb.q[-1],bb.q[-1])
    n=int(cap//step)
    need(n>0,'Недостаточная глубина')
    qty=step*(size//step) if mode=='base' else step*(bb.quantity(size)//step)
    need(qty>=max(step,la.minimum,lb.minimum),'Объём меньше минимума')
    need(qty<=n*step,'Мало глубины или превышен лимит')
    target=sb.p[0]*(1+goal/100)
    scale=target/ba.p[0]
    def exit_buy(value,q):
        return q*target+(value-q*ba.p[0])*scale
    def values(q):
        return sa.value(q),bb.value(q),ba.value(q),sb.value(q)
    def gain(q):
        short,long,buy,sell=values(q)
        cost=exit_buy(buy,q)
        return short-long+sell-cost-((short+cost)*fa+(long+sell)*fb)/100
    short,long,buy,sell=values(qty)
    cost=exit_buy(buy,qty)
    need(min(short,buy,cost)>=la.notional and min(long,sell)>=lb.notional,'Номинал меньше минимума')
    # Marginal proceeds decrease with depth. Only a prefix can have positive P&L.
    lo,hi=0,n
    if gain(step)>0:
        while lo<hi:
            mid=(lo+hi+1)//2
            if gain(step*mid)>0:lo=mid
            else:hi=mid-1
    profitable=step*lo
    if profitable and profitable<qty:
        x,y,u,v=values(profitable)
        if profitable<max(la.minimum,lb.minimum) or min(x,u,exit_buy(u,profitable))<la.notional or min(y,v)<lb.notional:profitable=D(0)
    gross=short-long+sell-cost
    fees=((short+cost)*fa+(long+sell)*fb)/100
    slip=qty*(sa.p[0]-bb.p[0]+sb.p[0]-target)-gross
    instant=short-long+sell-buy-((short+buy)*fa+(long+sell)*fb)/100
    return dict(**liquidity(a,b,la,lb,qty,size,mode),qty=qty,notional=long,entry=(short/long-1)*100,close=(buy/sell-1)*100,
                net=gross-fees,pct=(gross-fees)*100/long,fees=fees,slip=max(D(0),slip),instant=instant,
                cap=n*step,capCost=bb.value(n*step),profitable=profitable,profitableCost=bb.value(profitable))


def band_qty(curve,bid,bps):
    # All consumed prices, including the last partial level, must lie in the band.
    key=(bid,bps)
    if key not in curve.bands:
        edge=curve.p[0]*(10000-bps if bid else 10000+bps)/10000
        lo,hi=0,len(curve.p)
        while lo<hi:
            mid=(lo+hi)//2
            if (curve.p[mid]>=edge if bid else curve.p[mid]<=edge):lo=mid+1
            else:hi=mid
        curve.bands[key]=curve.q[lo]
    return curve.bands[key]

def liquidity(a,b,la,lb,q,size,mode):
    step=common(la.step,lb.step)
    sides=(a[0],b[1],a[1],b[0])
    bands={}
    for bps in (5,10,20,50,100):
        volumes=[band_qty(c,i in (0,3),bps) for i,c in enumerate(sides)]
        index=min(range(4),key=volumes.__getitem__)
        depth=volumes[index]
        # Exchange limits apply to the position itself, not the unused depth buffer.
        caps=[]
        for reserve in (100,150,200):
            cap=min(depth*100/reserve,la.maximum,lb.maximum)
            qty=(cap//step)*step
            if (qty<max(step,la.minimum,lb.minimum)
                or min(c.value(qty) for c in a)<la.notional
                or min(c.value(qty) for c in b)<lb.notional):
                qty=D(0)
            caps.append(dict(qty=qty,cost=b[1].value(qty),ok=q<=qty,
                             side=index if depth*100/reserve<=min(la.maximum,lb.maximum) else 4))
        bands[bps]=caps
    actual=b[1].value(q) if mode=='usdt' else q
    return dict(bands=bands,fillPct=actual*100/size)
