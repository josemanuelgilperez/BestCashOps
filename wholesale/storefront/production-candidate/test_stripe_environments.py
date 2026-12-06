import unittest,os,json,time,hmac,hashlib
from unittest.mock import patch
from runtime_config import RuntimeConfig
from stripe_test import StripeTest
from commerce import RuleError
class EnvironmentTests(unittest.TestCase):
 def config(self,enabled=False):return RuntimeConfig.from_env({'COMMERCE_MODE':'live','STRIPE_LIVE_ACCOUNT_ID':'acct_1UIkiYCseqjgTv6Y','PAYMENTS_ENABLED':'true' if enabled else 'false'})
 def test_live_disabled_until_enabled(self):
  with patch.dict(os.environ,{'STRIPE_LIVE_SECRET_KEY':'rk_live_dummy','STRIPE_LIVE_WEBHOOK_SECRET':'whsec_dummy'},clear=True):self.assertFalse(StripeTest(self.config()).ready())
 def test_test_key_rejected_in_live(self):
  with patch.dict(os.environ,{'STRIPE_LIVE_SECRET_KEY':'sk_test_dummy'},clear=True):
   with self.assertRaises(RuleError):StripeTest(self.config())
 def test_urls_namespace_and_identity(self):
  with patch.dict(os.environ,{},clear=True):adapter=StripeTest(self.config())
  calls=[];adapter.request=lambda path,data,idempotency:calls.append((path,data,idempotency))
  adapter.checkout({'id':'pid','order_id':'ORDER','kind':'deposit','amount':9680,'expires':12345});path,data,key=calls[0]
  self.assertEqual(data['success_url'],'https://ventadelotes.bestcash.es/mi-cuenta/?pago=pendiente');self.assertNotIn('PRUEBAS',data['line_items[0][price_data][product_data][name]']);self.assertEqual(key,'bc-live-pid')
 def test_live_webhook_rejects_signed_test_event(self):
  with patch.dict(os.environ,{'STRIPE_LIVE_SECRET_KEY':'rk_live_dummy','STRIPE_LIVE_WEBHOOK_SECRET':'whsec_dummy'},clear=True):adapter=StripeTest(self.config(True))
  stamp=str(int(time.time()))
  def signed(live):
   raw=json.dumps({'livemode':live}).encode();sig=hmac.new(b'whsec_dummy',stamp.encode()+b'.'+raw,hashlib.sha256).hexdigest();return raw,'t='+stamp+',v1='+sig
  with self.assertRaises(RuleError):adapter.event(*signed(False))
  self.assertTrue(adapter.event(*signed(True))['livemode'])
if __name__=='__main__':unittest.main()
