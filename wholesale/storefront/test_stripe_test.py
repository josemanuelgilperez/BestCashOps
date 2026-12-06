import hashlib,hmac,json,time,unittest
from unittest.mock import patch
from stripe_test import StripeTest
from commerce import RuleError
class StripeBoundary(unittest.TestCase):
 def test_live_key_rejected(self):
  with patch.dict('os.environ',{'STRIPE_TEST_SECRET_KEY':'sk_live_NOT_A_REAL_KEY'}):
   with self.assertRaises(RuleError):StripeTest()
 def test_signature_body_and_age(self):
  with patch.dict('os.environ',{'STRIPE_TEST_SECRET_KEY':'sk_test_fixture','STRIPE_TEST_WEBHOOK_SECRET':'whsec_fixture'}):
   gateway=StripeTest();stamp=str(int(time.time()));raw=json.dumps({'id':'evt_fixture','livemode':False}).encode();sig=hmac.new(b'whsec_fixture',stamp.encode()+b'.'+raw,hashlib.sha256).hexdigest();header='t='+stamp+',v1='+sig
   self.assertEqual(gateway.event(raw,header)['id'],'evt_fixture')
   with self.assertRaises(RuleError):gateway.event(raw+b' ',header)
   with self.assertRaises(RuleError):gateway.event(raw,'t=1,v1='+sig)
 def test_no_account_no_checkout(self):
  with patch.dict('os.environ',{'STRIPE_TEST_SECRET_KEY':'','STRIPE_TEST_WEBHOOK_SECRET':''}):
   gateway=StripeTest();self.assertFalse(gateway.ready())
   with self.assertRaises(RuleError):gateway.request('checkout/sessions',{})
class RecoveryBoundary(unittest.TestCase):
 def test_paginated_session_search_and_event_timestamp(self):
  with patch.dict('os.environ',{'STRIPE_TEST_SECRET_KEY':'sk_test_fixture','STRIPE_TEST_WEBHOOK_SECRET':'whsec_fixture'}):
   gateway=StripeTest()
   pages=[{'data':[{'id':'cs_test_other','client_reference_id':'other'}],'has_more':True},{'data':[{'id':'cs_test_match','client_reference_id':'payment'}],'has_more':False}]
   with patch.object(gateway,'request',side_effect=pages) as request:
    result=gateway.recover_session({'id':'payment','created':1000});self.assertEqual(result['id'],'cs_test_match');self.assertIn('starting_after=cs_test_other',request.call_args.args[0])
   event={'id':'evt_ok','created':1010,'data':{'object':{'id':'cs_test_match','payment_status':'paid'}}}
   with patch.object(gateway,'request',return_value={'data':[event],'has_more':False}):self.assertEqual(gateway.confirmation(result,{'created':1000})['created'],1010)
if __name__=='__main__':unittest.main()
