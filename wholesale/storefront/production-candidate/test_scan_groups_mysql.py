import sys
import unittest
from test_scan_pallets_mysql import Tests
import scan_pallets as p
class Groups(Tests):
 def setUp(self):
  super().setUp()
  with self.s.inventory.tx() as q:
   q.execute('SELECT DATABASE() AS db');assert q.fetchone()['db']=='bestcash_scan_test'
   q.execute("UPDATE bestcash_scan_test.amazon_delivery SET BOL='BOLTEST001',PkgID=CASE WHEN ItemId='test-1' THEN 'PKGTEST001' ELSE 'PKGTEST002' END WHERE ItemId IN ('test-1','test-2')")
 def group(self,r,code):
  g=p.lookup(self.s,'admin',{'barcode':code});return p.add_group(self.s,'admin',{'id':r['id'],'version':r['version'],'barcode':code,'group_version':g['version']})
 def test_package_adds_all_units_and_rescan_does_not_duplicate(self):
  r=self.group(self.draft(),'PKGTEST001');self.assertEqual(r['totals']['units'],3)
  with self.assertRaises(ValueError):self.group(r,'PKGTEST001')
  self.assertEqual(p.lookup(self.s,'admin',{'barcode':'PKGTEST001'})['remaining_units'],0)
 def test_bol_multiple_packages_and_existing_units(self):
  r=self.add(self.draft(),quantity=1);g=p.lookup(self.s,'admin',{'barcode':'BOLTEST001'});self.assertEqual(g['kind'],'bol');self.assertEqual(len(g['packages']),2);self.assertEqual(g['remaining_units'],5)
  with self.assertRaisesRegex(ValueError,'varias cajas'):self.group(r,'BOLTEST001')
  self.assertEqual(p.read(self.s,'admin',{'id':r['id']})['totals']['units'],1)
  with self.assertRaisesRegex(ValueError,'unidades ya asignadas'):self.group(r,'PKGTEST001')
  r=self.add(r,quantity=3);r=self.group(r,'PKGTEST002');self.assertEqual(r['totals']['units'],6);self.assertEqual(len(r['lines']),2)
 def test_stale_preview_atomic_and_other_draft(self):
  r=self.draft();g=p.lookup(self.s,'admin',{'barcode':'PKGTEST001'});self.group(self.draft(),'PKGTEST001')
  with self.assertRaises(ValueError):p.add_group(self.s,'admin',{'id':r['id'],'version':r['version'],'barcode':'PKGTEST001','group_version':g['version']})
  self.assertEqual(p.read(self.s,'admin',{'id':r['id']})['totals']['units'],0)
  r=self.group(r,'PKGTEST002');self.assertEqual(r['totals']['units'],3)
 def test_single_package_bol_adds_all_units(self):
  with self.s.inventory.tx() as q:q.execute("UPDATE amazon_delivery SET BOL='BOLTEST002' WHERE ItemId='test-2'")
  r=self.group(self.draft(),'BOLTEST001');self.assertEqual(r['totals']['units'],3)
if __name__=='__main__':unittest.main()
