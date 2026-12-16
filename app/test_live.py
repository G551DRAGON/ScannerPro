import asyncio,unittest
from unittest.mock import patch
from decimal import Decimal as D
import live
from depth import Lot

class Streams(unittest.TestCase):
    def setUp(self):
        self.lot=Lot(D('.001'),D('.001'),mult=D('.01'))
        self.t=live.now()
        self.a=self.book('binance')
        self.b=self.book('bitget')
    def book(self,id):
        return live.normalize(id,'USDT',self.lot,self.t,[[100,60],[99,90]],[[101,10],[102,200]])
    def result(self):
        feeds={b['id']:('WS',b,self.lot) for b in (self.a,self.b)}
        with patch.object(live.hub,'read',return_value=feeds):
            return live.handle('/live/BTCUSDT/binance/bitget/base/1/0.01/0.02/bitget,binance')
    def test_depth(self):
        r=self.result()
        self.assertEqual(r['calc']['buyB']['price'],D('101.9'))
        self.assertEqual(r['calc']['sellA']['price'],D('99.6'))
    def test_crossed(self):
        with self.assertRaises(ValueError):live.normalize('gate','USDT',self.lot,self.t,[[102,1]],[[101,1]])
    def test_duplicate(self):
        with self.assertRaises(ValueError):live.normalize('gate','USDT',self.lot,self.t,[[100,1],[100,2]],[[101,1]])
    def test_skew(self):
        self.b['ts']-=2000
        self.assertNotIn('calc',self.result())
    def test_stale(self):
        self.b['ts']-=5100
        self.assertNotIn('books',self.result())
    def test_quote(self):
        self.b['quote']='USDC'
        self.assertNotIn('calc',self.result())
    def test_receive_time(self):
        self.assertTrue(live.normalize('dydx','USDC',self.lot,None,[[100,1]],[[101,1]])['localTime'])
    def test_unknown(self):
        with self.assertRaises(ValueError):live.handle('/live/BTCUSDT/binance/bitget/base/1/0/0/binance,bitget,bad')
    def test_adapters(self):
        import ccxt.pro as pro
        self.assertEqual(len(live.IDS),22)
        for id in live.IDS.values():
            if id!='bitunix':self.assertTrue(hasattr(getattr(pro,id),'watch_order_book'))

class Retry(unittest.IsolatedAsyncioTestCase):
    async def test_disconnect_and_recovery(self):
        h=live.Hub()
        key=('BTCUSDT','binance')
        h.until[key]=1
        calls=[]
        async def fake(id,s,emit):
            calls.append(id)
            emit({'ts':live.now()},None)
            if len(calls)==1:raise ConnectionError()
            raise asyncio.CancelledError()
        async def sleep(t):
            self.assertIsNone(h.data[key][1])
            self.assertIn('повтор',h.data[key][0])
        with patch.object(live,'stream',fake),patch.object(asyncio,'sleep',sleep):
            with self.assertRaises(asyncio.CancelledError):await h.run(key)
        self.assertEqual(len(calls),2)
        self.assertEqual(h.data[key][0],'WS')

class QuoteRelay(unittest.TestCase):
    def test_gate_last_not_mark(self):
        msg={'channel':'futures.tickers','event':'update','time_ms':1234,
             'result':[{'contract':'ETH_USDT','last':'10'},{'contract':'BTC_USDT','last':'11','mark_price':'99'}]}
        self.assertEqual(live.ticker_value('gate','BTCUSDT',msg),('11',1234))
        self.assertIsNone(live.ticker_value('gate','XRPUSDT',msg))

    def test_bingx_symbol(self):
        msg={'dataType':'BTC-USDT@ticker','data':{'s':'BTC-USDT','c':'11','E':1234}}
        self.assertEqual(live.ticker_value('bingx','BTCUSDT',msg),('11',1234))
        msg['data']['s']='ETH-USDT'
        self.assertIsNone(live.ticker_value('bingx','BTCUSDT',msg))

    def test_other_feeds(self):
        messages={'bitget':dict(arg=dict(instId='BTCUSDT'),data=[dict(lastPr='11',ts=1234)]),
                  'bybit':dict(topic='tickers.BTCUSDT',data=dict(lastPrice='11'),ts=1234),
                  'binance':dict(e='aggTrade',s='BTCUSDT',p='11',T=1234),
                  'okx':dict(arg=dict(instId='BTC-USDT-SWAP'),data=[dict(last='11',ts=1234)])}
        for venue,msg in messages.items():
            self.assertEqual(live.ticker_value(venue,'BTCUSDT',msg),('11',1234))
            self.assertIsNone(live.ticker_value(venue,'ETHUSDT',msg))

    def test_old_relay_data(self):
        rows={'gate':('WS',dict(ts=live.now()-6000,price=10),None),
              'okx':('WS',dict(ts=live.now(),price=11),None)}
        with patch.object(live.quotes,'read',return_value=rows):
            self.assertEqual(list(live.quote_snapshot('/quotes/BTCUSDT/gate,okx')),['okx'])

    def test_invalid_venue(self):
        with self.assertRaises(ValueError):live.quote_snapshot('/quotes/BTCUSDT/unknown')

class Radar(unittest.TestCase):
    path='/radar/BTCUSDT,ETHUSDT/usdt/100/0/binance:0.06,bitget:0.06'
    def setUp(self):
        import tempfile
        from pathlib import Path
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db=Path(tmp.name)/'spread.db'
        self.t=1800000000000
        lot=Lot(D('.001'),D('.001'))
        self.feeds={i:('WS',live.normalize(i,'USDT',lot,self.t,[[100,60]],[[101,10]]),lot) for i in ['binance','bitget']}
        for p in (patch.object(live,'now',return_value=self.t),patch.object(live,'archive',live.History(self.db)),patch.object(live.hub,'read',return_value=self.feeds)):
            p.start()
            self.addCleanup(p.stop)
    def test_history(self):
        self.assertEqual(len(live.radar(self.path)['rows']),4)
        live.archive=live.History(self.db)
        live.radar(self.path)
        path='/history/BTCUSDT/binance/bitget/USDT/usdt/100.00/1'
        self.assertEqual(len(live.read_history(path)['points']),1)
        self.assertFalse(live.read_history(path.replace('100.00','101'))['points'])
    def test_time_and_quote(self):
        b=self.feeds['bitget'][1]
        for offset in (1600,6000):
            b['ts']=self.t-offset
            self.assertFalse(live.radar(self.path)['rows'])
        b.update(ts=self.t,quote='USDC')
        self.assertFalse(live.radar(self.path)['rows'])
    def test_invalid(self):
        for s in ['AAA,BBB,CCC,DDD','BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT','']:
            with self.assertRaises(ValueError):live.radar(self.path.replace('BTCUSDT,ETHUSDT',s))
    def test_history_unavailable(self):
        with patch.object(live.archive,'record',side_effect=OSError):
            x=live.radar(self.path)
            self.assertTrue(x['historyError'])
            self.assertEqual(len(x['rows']),4)

class TileTests(unittest.TestCase):
    def test_allowed(self):
        import server
        for url in server.TILE_URLS.values():self.assertTrue(server.allowed(url))
        for path in ('/tiles/other:1','/tiles/bybit:-1','/tiles/gate:abc','/tiles/'):
            with self.assertRaises(ValueError):server.tiles.snapshot(path)

    def test_independent_refresh(self):
        import threading,server,json,time
        h=server.TilePool()
        gate=threading.Event()
        def load(url,*args):
            if url==server.TILE_URLS['gate']:gate.wait(4)
            return 200,b'[{"price":"1"}]','ok'
        with patch.object(server,'load',side_effect=load) as mock:
            try:
                for _ in range(100):
                    data=json.loads(h.snapshot('/tiles/gate:0,okx:0'))
                    if 'data' in data['okx'] and mock.call_count==2:break
                    time.sleep(.01)
                self.assertTrue(data['gate']['running'])
                self.assertEqual(data['okx']['data'][0]['price'],'1')
                same=json.loads(h.snapshot('/tiles/okx:'+str(data['okx']['stamp'])))
                self.assertNotIn('data',same['okx'])
                self.assertEqual(mock.call_count,2)
            finally:gate.set()

    def test_backoff(self):
        import server,time
        pool=server.TilePool()
        row={'start':live.now(),'fails':0}
        with patch.object(server,'load',return_value=(429,b'{}','HTTP-429')):
            pool.refresh('bybit',row)
        self.assertGreater(row['due']-time.monotonic(),119)
        self.assertIsNone(row['raw'])
        self.assertFalse(row['running'])

    def test_expiry(self):
        with patch.object(live.quotes,'read',return_value={'gate':('WS',dict(ts=live.now()-7000,price=10),None)}):
            self.assertNotIn('price',live.channels('/channels/BTCUSDT/gate')['gate'])
        with self.assertRaises(ValueError):live.channels('/channels/BTCUSDT/unknown')

    def test_bundle(self):
        received=[]
        async def send(i,s,emit):
            self.assertEqual(s,'1000FLOKIUSDT')
            emit(dict(ts=live.now(),price=D('0.01377')),None)
        with patch.object(live,'ticker_stream',send):
            asyncio.run(live.quotes.connect('binance','FLOKIUSDT',lambda q,_:received.append(q['price'])))
        self.assertEqual(received,[D('0.00001377')])

class FastChannels(unittest.TestCase):
    def test_subscriptions(self):
        for i in live.TICKERS:
            if i!='binance':self.assertTrue(live.subscription(i,'BTCUSDT'),i)
        self.assertEqual(live.subscription('kucoin','BTCUSDT')['symbol'],'XBTUSDTM')
    def test_units_and_identity(self):
        samples={
            'phemex':dict(symbol='BTCUSDT',trades_p=[[1700000000000000000,'Buy','11','5']]),
            'kucoin':dict(T='trade.FUTURES',d=dict(s='XBTUSDTM',M='1700000000000000000',p='11')),
            'whitebit':dict(method='trades_update',params=['BTC_PERP',[dict(time=1700000000,price='11')]]),
            'bitunix':dict(ch='ticker',symbol='BTCUSDT',ts=1700000000000,data=dict(s='BTCUSDT',la='11')),
            'htx':dict(ch='market.BTC-USDT.detail',tick=dict(close='11'),ts=1700000000000),
            'crypto':dict(result=dict(channel='ticker',instrument_name='BTCUSD-PERP',data=[dict(i='BTCUSD-PERP',a='11',t=1700000000000)])),
            'deribit':dict(method='subscription',params=dict(data=dict(instrument_name='BTC-PERPETUAL',last_price='11',timestamp=1700000000000))),
            'dydx':dict(channel='v4_markets',contents=dict(oraclePrices={'BTC-USD':dict(oraclePrice='11',effectiveAt='2023-11-14T22:13:20Z')})),
            'weex':dict(s='BTCUSDT',e='trade',d=[dict(p='11',T=1700000000000),dict(p='10',T=1699999999000)])}
        for venue,msg in samples.items():
            with self.subTest(venue=venue):
                self.assertEqual(live.ticker_value(venue,'BTCUSDT',msg),('11',1700000000000))
                self.assertIsNone(live.ticker_value(venue,'ETHUSDT',msg))
    def test_bbo(self):
        msg=dict(channel='bbo',data=dict(coin='kFLOKI',time=55,bbo=[dict(px='0.012'),dict(px='0.014')]))
        self.assertEqual(live.fast_value('hyperliquid','FLOKIUSDT',msg),(D('0.000013'),55))
        msg['data']['bbo'].reverse()
        self.assertIsNone(live.fast_value('hyperliquid','FLOKIUSDT',msg))
    def test_acks(self):
        for i in live.TICKERS:self.assertIsNone(live.ticker_value(i,'BTCUSDT',dict(result=True,id=1)))

class QuoteFrames(unittest.TestCase):
    def test_formats(self):
        import gzip,zlib
        payload=b'{"T":"trade.FUTURES","d":{"p":"10","s":"XBTUSDTM","M":"1700000000000000000"}}'
        for frame in [payload,gzip.compress(payload),zlib.compress(payload),zlib.compress(payload,wbits=-15)]:
            import json
            msg=json.loads(live.decode_frame(frame))
            self.assertEqual(live.fast_value('kucoin','BTCUSDT',msg),('10',1700000000000))
        self.assertEqual(live.subscription('kucoin','BTCUSDT')['action'],'SUBSCRIBE')
    def test_reject_frames(self):
        import gzip
        for frame in (b'?',gzip.compress(b'X'*300000),gzip.compress(b'{}')[:-3]):
            with self.assertRaises(ValueError):live.decode_frame(frame)
    def test_delays(self):
        self.assertEqual([live.retry_seconds('HTTP 503',n,True) for n in range(1,6)],[5,10,20,40,60])
        self.assertEqual(live.retry_seconds('HTTP 429',1,True),60)

class TileReliability(unittest.TestCase):
    def test_weex_channels(self):
        self.assertEqual(set(live.subscription('weex','BTCUSDT')['params']),{'BTCUSDT@ticker','BTCUSDT@trade'})

    def test_weex_last_trade(self):
        msg=dict(s='BTCUSDT',e='ticker',E=123,d=[dict(c='11',m='99',C=120)])
        self.assertEqual(live.ticker_value('weex','BTCUSDT',msg),('11',120))
        self.assertFalse(live.ticker_value('weex','ETHUSDT',msg))
        msg['E']=118
        self.assertEqual(live.ticker_value('weex','BTCUSDT',msg),('11',118))

    def test_stale_channel(self):
        data={'htx':('WS',dict(ts=5000,price=10),None)}
        with patch.object(live,'now',return_value=10000),patch.object(live.quotes,'read',return_value=data):
            self.assertEqual(live.channels('/channels/BTCUSDT/htx')['htx'],{'status':'Нет цены · 5 с'})
            data['htx'][1]['ts']+=1
            self.assertEqual(live.channels('/channels/BTCUSDT/htx')['htx']['price'],10)

    def test_gzip_limit(self):
        import gzip,io,server
        r=io.BytesIO(gzip.compress(b'123456'))
        r.headers={'Content-Encoding':'gzip'}
        self.assertEqual(server.read_json_body(r,4),b'12345')

class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.t=live.now()
        self.lot=Lot(D('.1'),D('.1'))
        self.data={i:(live.normalize(i,'USDT',self.lot,self.t,[[99,10]],[[100,10]]),self.lot) for i in ('okx','bingx')}
    def pairs(self,buffer=1):
        with patch.object(live,'now',return_value=self.t):
            return live.Catalog.compare(self.data,D('100'),10,buffer)['pairs']
    def test_roundtrip(self):
        self.assertEqual([x['ok'] for x in self.pairs()],[True,True])
        self.data['okx'][0]['asks']=[(D(100),D('1.1'))]
        self.assertEqual([x['ok'] for x in self.pairs()],[False,False])
        self.assertTrue(all(x['ok'] for x in self.pairs(0)))
    def test_thin(self):
        self.data['bingx'][0]['bids']=[(D(99),D('.1'))]
        self.assertEqual([x['ok'] for x in self.pairs()],[False,False])
    def test_no_rating_on_error_or_skew(self):
        for age in [1501,5001]:
            self.data['okx'][0]['ts']=self.t-age
            self.assertEqual(self.pairs(),[])
        self.data['okx']='HTTP 403'
        self.assertEqual(self.pairs(),[])
    def test_inputs(self):
        for bad in ['BTCUSDT/okx,okx/1/10/1','BTCUSDT/okx,unknown/1/10/1','BTCUSDT/okx,bingx/1/9/1','BTCUSDT/okx,bingx/0/10/1']:
            with self.assertRaises(ValueError):live.catalog.read('/catalog/'+bad)
    def test_bounded(self):
        c=live.Catalog()
        with patch.object(c,'book',side_effect=lambda i,s:self.data[i]):
            path='/catalog/BTCUSDT/okx,bingx/100/10/1'
            self.assertEqual(len(c.read(path)['pairs']),2)
            self.assertTrue(c.read(path)['wait'])

class FundingMarkets(unittest.TestCase):
    def setUp(self):
        import server
        self.api=server
        self.cache=server.MarketCache()
        self.t=1800000000000
        p=patch.object(live,'now',return_value=self.t)
        p.start()
        self.addCleanup(p.stop)

    def test_priority(self):
        self.assertEqual(len(set(self.api.PRIORITY)),21)
        with patch.object(self.cache,'get',return_value=(None,0,'offline')):
            rows=self.cache.read('/markets/BTCUSDT/'+','.join(self.api.PRIORITY)+'/full')
            self.assertEqual(len(rows),21)
            self.assertEqual(rows['kraken']['quote'],'USD')
            self.assertFalse(any('rate' in x for x in rows.values()))

    def test_reject(self):
        for path in ('/markets/aUSDT/okx/full','/markets/BTCUSDT/alien/full','/markets/BTCUSDT/okx/post'):
            with self.assertRaises(ValueError):self.cache.read(path)

    def test_units(self):
        f=self.api.funding
        self.assertEqual(f('gate',dict(funding_rate='-0.0004',funding_next_apply=1800003600,funding_interval=14400)),
                         dict(rate=-0.0004,next=self.t+3600000,hours=4))
        self.assertAlmostEqual(f('bitunix',dict(fundingRate='0.002531'))['rate'],.00002531)
        self.assertEqual(f('okx',dict(fundingRate='0',fundingTime=self.t+1000,nextFundingTime=self.t+7201000))['hours'],2)
        self.assertIsNone(f('binance',dict(lastFundingRate='NaN'))['rate'])
        self.assertIsNone(f('binance',dict(lastFundingRate='0'))['hours'])

    def test_symbols(self):
        pick=self.api.instrument
        self.assertEqual(pick('kucoin','BTCUSDT',dict(data=[{'symbol':'XBTUSDTM'}]))['symbol'],'XBTUSDTM')
        with self.assertRaises(StopIteration):pick('blofin','BTCUSDT',dict(data=[{'instId':'BTC-USD'}]))
        with self.assertRaises(ValueError):pick('binance','BTCUSDT',dict(symbol='ETHUSDT'))

    def test_turnover(self):
        t=self.api.ticker
        self.assertEqual(t('okx',dict(volCcy24h='4',last='50')),dict(price=50,turnover=200,approx=True))
        self.assertIsNone(t('okx',dict(vol24h=1000,last=2))['turnover'])
        self.assertEqual(t('binance',dict(quoteVolume=250,lastPrice=12))['turnover'],250)
        self.assertIsNone(t('bitget',dict(quoteVolume=-1))['turnover'])

    def test_clock_and_errors(self):
        with patch.object(self.cache,'get',return_value=(dict(result=dict(list=[dict(symbol='BTCUSDT',nextFundingTime=self.t-1000,fundingRate='.01',turnover24h='350',lastPrice='1')])),self.t,'')):
            x=self.cache.read('/markets/BTCUSDT/bybit/full')['bybit']
            self.assertIsNone(x['rate'])
            self.assertEqual(x['turnover'],350)
        with patch.object(self.cache,'get',side_effect=[(None,0,'HTTP 403'),(dict(symbol='BTCUSDT',lastFundingRate='0',nextFundingTime=self.t+60000),self.t,'')]):
            x=self.cache.read('/markets/BTCUSDT/binance/full')['binance']
            self.assertEqual(x['rate'],0)
            self.assertEqual(x['qError'],'HTTP 403')

    def test_phemex_result(self):
        for k in ('result','data'):
            x=self.api.instrument('phemex','ETHUSDT',{k:[dict(symbol='ETHUSDT',turnoverRv='340',closeRp='100')]})
            self.assertEqual(self.api.ticker('phemex',x),dict(price=100,turnover=340,approx=False))

    def test_poloniex_upcoming(self):
        x=self.api.funding('poloniex',dict(fT=self.t,nFT=self.t+14400000,fR='.005',nFR='-.0002'))
        self.assertEqual(x,dict(rate=-.0002,next=self.t+14400000,hours=4))

    def test_shared_cache(self):
        with patch.object(self.cache.pool,'submit') as submit:
            for symbol in ('BTCUSDT','ETHUSDT'):
                self.cache.read('/markets/'+symbol+'/lbank/full')
            self.assertEqual(submit.call_count,1)

class Overview132(unittest.TestCase):
    def test_asset_keys(self):
        import server
        for i,x in [('okx',dict(instId='BTC-USDT-SWAP')),('kucoin',dict(symbol='XBTUSDTM')),('bitfinex',['tBTCF0:USTF0']),('gate',dict(name='BTC_USDT')),('htx',dict(contract_code='BTC-USDT'))]:
            self.assertEqual(server.bulk_symbol(i,x),'BTCUSDT')
        for v in ['BTCUSDC','BTCUSDT_260126','<BTC>USDT']:
            self.assertIsNone(server.bulk_symbol('binance',dict(symbol=v)))

    def test_funding_catalog(self):
        import server
        t=live.now()
        data=[dict(symbol=s,lastFundingRate='0',nextFundingTime=t+d) for s,d in [('BTCUSDT',15000),('ETHUSDT',15000),('SOLUSDT',-1)]]
        self.assertEqual(server.collect_bulk('binance','rates',data,t),{'BTCUSDT':[0,t+15000,None],'ETHUSDT':[0,t+15000,None]})

    def test_spread_sources(self):
        import server
        t=live.now()
        data=[dict(symbol=s,bidPrice=bid,askPrice=2,time=ts) for s,bid,ts in [('BTCUSDT',1,t),('ETHUSDT',2,t),('SOLUSDT',1,t-14000)]]
        self.assertEqual(server.collect_bulk('binance','tops',data,t),{'BTCUSDT':[1,2]})
        for path in ['/universe/tops/invalid','/universe/bad/okx']:
            with self.assertRaises(ValueError):server.universe(path)

    def test_reserve_priority(self):
        r=live.BookReserve()
        t=live.now()
        x=('REST',dict(ts=t),None)
        r.data['BTCUSDT','okx']=(float('inf'),x)
        def merged(book):return r.merge('BTCUSDT',{'okx':('WS',book,None)})['okx'][0]
        self.assertEqual(merged(dict(ts=t)),'WS')
        self.assertEqual(merged(None),'REST')
        self.assertEqual(merged(dict(ts=t-8000)),'REST')
        x[1]['ts']=t-8000
        self.assertNotEqual(merged(None),'REST')
