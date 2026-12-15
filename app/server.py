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
        elif self.path.startswith(('/catalog/','/depth/','/live/','/quotes/','/channels/','/radar/','/history/')) and self.headers.get('X-Scanner')=='1':
            try:
                if self.path.startswith('/catalog/'):result=live.catalog.read(self.path)
                elif self.path.startswith('/radar/'):result=live.radar(self.path)
                elif self.path.startswith('/history/'):result=live.read_history(self.path)
                elif self.path.startswith('/channels/'):result=live.channels(self.path)
                elif self.path.startswith('/quotes/'):result=live.quote_snapshot(self.path)
                elif self.path.startswith('/live/'):result=live.handle(self.path)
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
