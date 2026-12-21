import unittest
from cdp_connector.catalog import select_open_turbo_m1

class CatalogTests(unittest.TestCase):
    def test_selects_every_open_turbo_m1_without_fixed_cap(self):
        actives={}
        for i in range(250):
            actives[str(i)]={'id':i,'name':f'ASSET{i}','enabled':True,'is_suspended':False,
                'schedule':[[100,200]],'option':{'expiration_times':[60]}}
        result=select_open_turbo_m1({'turbo':{'actives':actives}},150)
        self.assertEqual(len(result),250)

    def test_filters_closed_disabled_suspended_and_non_m1(self):
        items={
          '1':{'id':1,'name':'OPEN','enabled':True,'is_suspended':False,'schedule':[[100,200]],'option':{'expiration_times':[60]}},
          '2':{'id':2,'name':'CLOSED','enabled':True,'is_suspended':False,'schedule':[[0,100]],'option':{'expiration_times':[60]}},
          '3':{'id':3,'name':'DISABLED','enabled':False,'is_suspended':False,'schedule':[[100,200]],'option':{'expiration_times':[60]}},
          '4':{'id':4,'name':'SUSPENDED','enabled':True,'is_suspended':True,'schedule':[[100,200]],'option':{'expiration_times':[60]}},
          '5':{'id':5,'name':'NO_M1','enabled':True,'is_suspended':False,'schedule':[[100,200]],'option':{'expiration_times':[300]}},
        }
        self.assertEqual([x['active_id'] for x in select_open_turbo_m1({'turbo':{'actives':items}},150)],[1])

if __name__=='__main__': unittest.main()
