import depth,live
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
def load(url,meta):
    if not allowed(url):return 400,b'{}','URL'
    payload=None
    if url=='https://api.hyperliquid.xyz/info':payload=json.dumps({'type':'metaAndAssetCtxs' if meta else 'allMids'}).encode()
    if not limit.acquire(timeout=3):return 503,b'{}','busy'
    try:
        request=req.Request(url,data=payload,headers={'Accept':'application/json','Content-Type':'application/json','User-Agent':'ScannerLive/1.0'})
        with req.build_opener(Fixed).open(request,timeout=10) as res:
            data=res.read(12*1024*1024+1)
            if len(data)>12*1024*1024:return 502,b'{}','oversize'
            if res.headers.get('Date') and not meta and 'funding' not in url and 'instruments-info' not in url:
                try:
                    if time.time()-parsedate_to_datetime(res.headers['Date']).timestamp()>60:return 502,b'{}','old-response'
                except (TypeError,ValueError):pass
            json.loads(data)
            return 200,data,'ok'
    except HTTPError as e:return (e.code if e.code>=400 else 502),b'{}','HTTP-'+str(e.code)
    except URLError as e:return 502,b'{}',type(e.reason).__name__
    except TimeoutError:return 504,b'{}','timeout'
    except (ValueError,OSError) as e:return 502,b'{}',type(e).__name__
    finally:limit.release()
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
        elif self.path.startswith(('/depth/','/live/','/quotes/','/radar/','/history/')) and self.headers.get('X-Scanner')=='1':
            try:
                if self.path.startswith('/radar/'):result=live.radar(self.path)
                elif self.path.startswith('/history/'):result=live.read_history(self.path)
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
