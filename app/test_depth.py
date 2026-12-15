import unittest
from depth import D,Lot,fill,budget_qty,calculate,verify,parse,specification,common,handle

def book(id,b,a):
    return dict(id=id,bids=[(D(b),D(2)),(D(b-1),D(5))],asks=[(D(a),D(2)),(D(a+1),D(5))],ts=5000)
class Depth(unittest.TestCase):
    def setUp(self):
        self.a=book('a',104,105);self.b=book('b',99,100)
        self.lot=Lot(D('.1'),D('.1'))
    def calc(self,q='4',mode='base'):
        return calculate(self.a,self.b,self.lot,self.lot,D(q),mode,D('.1'),D('.2'))
    def test_partial(self):
        x=fill(self.b['asks'],D(4));self.assertEqual((x['price'],x['value'],x['levels']),(D('100.5'),402,2))
    def test_direction(self):
        x=self.calc();self.assertEqual(x['entry'],(D(414)/402-1)*100);self.assertEqual(x['close'],(D(422)/394-1)*100)
        self.assertEqual(x['bestIn'],4);self.assertLess(x['entry'],x['bestIn'])
    def test_four_fees(self):
        x=self.calc();self.assertEqual(x['fee'],D('2.428'));self.assertEqual(x['instant'],D('-18.428'))
    def test_common(self):
        self.assertEqual(common(D('.002'),D('.003')),D('.006'))
    def test_rounding(self):
        x=self.calc('411','usdt');self.assertEqual(x['qty'],4);self.assertEqual(x['notional'],402)
    def test_short(self):
        with self.assertRaises(ValueError):self.calc('8')
        with self.assertRaises(ValueError):self.calc('1000','usdt')
        with self.assertRaises(ValueError):self.calc('0.01')
    def test_missing_exit(self):
        self.a['asks']=self.a['asks'][:1]
        with self.assertRaises(ValueError):self.calc()
    def test_stale(self):
        with self.assertRaises(ValueError):verify(self.a,self.b,11000)
    def test_mismatch(self):
        self.a['ts']=3400
        with self.assertRaises(ValueError):verify(self.a,self.b,5000)
    def test_gate(self):
        meta=dict(name='BTC_USDT',type='direct',quanto_multiplier='.0001',order_size_min=1,order_size_max=1200)
        lot=specification('gate','BTCUSDT',meta)
        x=parse('gate','BTCUSDT',dict(update=5,bids=[dict(p='8',s=30)],asks=[dict(p='9',s=10)]),lot)
        self.assertEqual(x['bids'][0][1],D('.003'))
    def test_okx(self):
        c=dict(instId='BTC-USDT-SWAP',ctValCcy='BTC',state='live',ctType='linear',ctVal='0.01',lotSz='0.1',minSz='0.1')
        lot=specification('okx','BTCUSDT',{'data':[c]})
        self.assertEqual(lot.step,D('.001'))
        c['ctValCcy']='USD'
        with self.assertRaises(ValueError):specification('okx','BTCUSDT',{'data':[c]})
    def test_bybit(self):
        x=parse('bybit','BTCUSDT',{'result':dict(s='BTCUSDT',ts=5000,a=[['101','1']],b=[['100','2']])},self.lot)
        self.assertEqual(x['asks'][0][0],101)
    def test_invalid(self):
        for price in ['102','0','NaN']:
            with self.assertRaises(ValueError):parse('binance','BTCUSDT',dict(T=1,bids=[[price,1]],asks=[[100,2]]),self.lot)
    def test_reject(self):
        for pair in ['gate/gate','binance/abc']:
            with self.assertRaises(ValueError):handle('/depth/BTCUSDT/'+pair+'/base/100/0/0',None)
    def scenario(self,q='1',fa='.1',fb='.2',mode='base'):
        from depth import assess,curves
        return assess(curves(self.a),curves(self.b),self.lot,self.lot,D(fa),D(fb),D(0),D(q),mode)
    def test_scenario(self):
        x=self.scenario()
        self.assertEqual((x['fees'],x['net'],x['slip'],x['cap']),(D('.601'),D('3.399'),0,7))
        self.assertEqual(x['instant'],self.calc('1')['instant'])
    def test_break_even(self):
        self.a=book('a',100,107)
        x=self.scenario('1','0','0')
        self.assertEqual((x['net'],x['profitable']),(0,0))
    def test_budget_and_slip(self):
        x=self.scenario('411',mode='usdt')
        self.assertEqual((x['qty'],x['notional']),(4,402))
        self.assertGreater(x['slip'],0)
        self.assertAlmostEqual(x['net']+x['fees']+x['slip'],D(16))
    def test_positive_prefix(self):
        self.a['bids']=[(D(101),D(2)),(D(90),D(5))]
        x=self.scenario('1','0','0')
        self.assertEqual(x['profitable'],D('2.1'))
        self.assertLess(self.scenario('2.2','0','0')['net'],0)
    def test_scenario_limit(self):
        with self.assertRaises(ValueError):self.scenario('7.1')
    def test_exit_limits_liquidity(self):
        self.b['bids']=[(D(99),D('1.4')),(D(98),D(10))]
        x=self.scenario()
        self.assertGreater(x['net'],0)
        one,buffered,double=x['bands'][10]
        self.assertTrue(one['ok'])
        self.assertFalse(buffered['ok'])
        self.assertEqual((buffered['side'],buffered['qty'],buffered['cost']),(3,D('.9'),90))
        self.assertEqual(double['cost'],70)
        self.assertEqual(self.calc('1')['bands'],x['bands'])
    def test_band_edges(self):
        self.b['asks']=[(D(100),D('.5')),(D('100.1'),D(1)),(D('100.11'),D(10))]
        x=self.scenario()
        self.assertFalse(x['bands'][5][0]['ok'])
        self.assertTrue(x['bands'][10][1]['ok'])
        self.assertEqual(x['bands'][10][0]['cost'],D('150.1'))
        self.assertTrue(x['bands'][20][2]['ok'])
    def test_insufficient_at_minimum(self):
        self.lot=Lot(D('.1'),D('1.5'))
        self.assertEqual(self.scenario('2')['bands'][10][1]['qty'],0)
    def test_maximum_is_not_buffered(self):
        self.lot=Lot(D('.1'),D('.1'),maximum=D(1))
        cap=self.scenario()['bands'][10][1]
        self.assertEqual((cap['qty'],cap['side'],cap['ok']),(1,4,True))
    def test_lot_rounding(self):
        self.lot=Lot(D(1),D(1))
        self.assertLess(self.scenario('190',mode='usdt')['fillPct'],95)
if __name__=='__main__':unittest.main()
