import unittest
from runtime_config import RuntimeConfig
class RuntimeConfigTests(unittest.TestCase):
 def test_defaults_are_staging(self):
  c=RuntimeConfig.from_env({});self.assertFalse(c.live);self.assertEqual(c.prefix,'/pruebas-lotes/api/commerce/');self.assertEqual(c.url('mi-cuenta/'),'https://recepcion.bestcash.es/pruebas-lotes/mi-cuenta/')
 def test_live_is_explicit_and_disabled_by_default(self):
  c=RuntimeConfig.from_env({'COMMERCE_MODE':'live','STRIPE_LIVE_ACCOUNT_ID':'acct_1UIkiYCseqjgTv6Y'});self.assertTrue(c.live);self.assertFalse(c.payments_enabled);self.assertEqual(c.url('api/commerce/webhook'),'https://ventadelotes.bestcash.es/api/commerce/webhook');self.assertNotEqual(c.cookie_name,RuntimeConfig.from_env({}).cookie_name)
 def test_cross_environment_and_wrong_account_rejected(self):
  for data in [{'COMMERCE_MODE':'live'},{'COMMERCE_ORIGIN':'https://ventadelotes.bestcash.es'},{'COMMERCE_MODE':'live','STRIPE_LIVE_ACCOUNT_ID':'acct_1UIkiYCseqjgTv6Y','COMMERCE_ORIGIN':'https://recepcion.bestcash.es'},{'COMMERCE_ORIGIN':'https://recepcion.bestcash.es@evil.example'},{'COMMERCE_BASE_PATH':'/../'}]:
   with self.subTest(data=data):
    with self.assertRaises(ValueError):RuntimeConfig.from_env(data)
 def test_live_frontend_and_backend_are_separate(self):
  c=RuntimeConfig.from_env({'COMMERCE_MODE':'live','STRIPE_LIVE_ACCOUNT_ID':'acct_1UIkiYCseqjgTv6Y'})
  self.assertEqual(c.url('mi-cuenta/'),'https://ventadelotes.bestcash.es/mi-cuenta/')
  self.assertEqual(c.api_url('webhook'),'https://recepcion.bestcash.es/api/lotes/webhook')
  self.assertEqual(c.prefix,'/api/lotes/')
if __name__=='__main__':unittest.main()
