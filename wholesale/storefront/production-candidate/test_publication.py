import hashlib,importlib.util,io,json,sys,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
from ftplib import error_perm
SPEC=importlib.util.spec_from_file_location('pub',Path(__file__).resolve().parents[2]/'scripts'/'publish_storefront.py')
pub=importlib.util.module_from_spec(SPEC);SPEC.loader.exec_module(pub)
from catalog_refresh import CatalogRefresh
class FTP:
 def __init__(self):self.data={};self.names=[];self.fail=False
 def size(self,p):
  if p not in self.data:raise error_perm('550 missing')
  return len(self.data[p])
 def retrbinary(self,cmd,write):
  p=cmd[5:]
  if p not in self.data:raise error_perm('550 missing')
  write(self.data[p])
 def mkd(self,p):pass
 def storbinary(self,cmd,stream):
  if self.fail:raise OSError('network failure')
  self.data[cmd[5:]]=stream.read()
 def rename(self,a,b):self.data[b]=self.data.pop(a);self.names.append(b)
 def delete(self,p):self.data.pop(p,None)
 def voidcmd(self,c):pass
class Tests(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
  self.root=Path(self.tmp.name)/'site';self.root.mkdir();self.ftp=FTP()
  config=Path(self.tmp.name)/'config';config.mkdir()
  isolation=patch.multiple(pub,STOREFRONT=config,ACTIVATION=config/'.private/publication.json',DIRECT_SHARES=config/'.private/direct-share-pages')
  isolation.start();self.addCleanup(isolation.stop)
  for rel in ['index.html','lotes/index.html','lotes/MP0001.html','assets/catalog.json','assets/commerce.js','robots.txt','sitemap.xml']:
   p=self.root/rel;p.parent.mkdir(parents=True,exist_ok=True);p.write_text('[]' if rel.endswith('json') else 'test')
 def test_incremental_and_release_committed_last(self):
  self.assertEqual(pub.publish(self.ftp,self.root)['uploaded'],7)
  self.assertEqual(self.ftp.names[-2:],['/assets/catalog.json','/storefront-release.json'])
  self.assertEqual(pub.publish(self.ftp,self.root)['uploaded'],0)
  (self.root/'index.html').write_text('changed')
  self.assertEqual(pub.publish(self.ftp,self.root)['uploaded'],1)
 def test_failed_transfer_preserves_last_release(self):
  pub.publish(self.ftp,self.root);before=self.ftp.data['/'+pub.RELEASE]
  (self.root/'index.html').write_text('new');self.ftp.fail=True
  with self.assertRaises(OSError):pub.publish(self.ftp,self.root)
  self.assertEqual(self.ftp.data['/'+pub.RELEASE],before)
 def test_removed_lot_becomes_unavailable_page(self):
  pub.publish(self.ftp,self.root);(self.root/'lotes/MP0001.html').unlink();pub.publish(self.ftp,self.root)
  self.assertIn(b'noindex',self.ftp.data['/lotes/MP0001.html']);self.assertIn(b'ya no',self.ftp.data['/lotes/MP0001.html'])
 def test_old_publisher_blocked_locally_and_remotely(self):
  activation=self.root/'activation.json'
  with patch.object(pub,'ACTIVATION',activation):
   pub.assert_legacy_allowed(self.ftp);pub.publish(self.ftp,self.root)
   with self.assertRaises(RuntimeError):pub.assert_legacy_allowed(self.ftp)
   activation.write_text(json.dumps({'template':pub.TEMPLATE,'domain':'ventadelotes.bestcash.es'}))
   with self.assertRaises(RuntimeError):pub.assert_legacy_allowed()
 def test_interrupted_release_forces_repair_even_if_source_reverted(self):
  pub.publish(self.ftp,self.root)
  self.ftp.data['/.storefront-uploading']=b'interrupted'
  self.ftp.data['/index.html']=b'partial newer content'
  self.assertEqual(pub.publish(self.ftp,self.root)['uploaded'],7)
  self.assertEqual(self.ftp.data['/index.html'],b'test')
  self.assertNotIn('/.storefront-uploading',self.ftp.data)
 def test_first_publication_retires_old_pallet_pages(self):
  store=self.root/'local-config';(store/'.private').mkdir(parents=True)
  (store/'.private/legacy-public-files.json').write_text(json.dumps(['lotes/MP0999.html','../secret.html']))
  # Configuration is separate from the public output directory.
  output=self.root/'site';output.mkdir()
  for p in list(self.root.iterdir()):
   if p.name not in ('local-config','site'):p.rename(output/p.name)
  with patch.object(pub,'STOREFRONT',store):pub.publish(self.ftp,output)
  self.assertIn(b'noindex',self.ftp.data['/lotes/MP0999.html'])
  self.assertNotIn('/secret.html',self.ftp.data)
 def test_private_files_rejected(self):
  (self.root/'.env').write_text('private')
  with self.assertRaises(ValueError):pub.files_in(self.root)
 def test_refresh_requires_matching_manifest_and_valid_catalog(self):
  raw=json.dumps([{'code':'MP0001','name':'Lote','category_name':'Hogar','category_slug':'hogar','precio_final':100,'pvp_total':500,'total_units':2,'status':'Disponible','images':[]}]).encode()
  release=json.dumps({'version':1,'template':pub.TEMPLATE,'catalog_sha256':hashlib.sha256(raw).hexdigest()}).encode()
  path=self.root/'catalog-copy.json';path.write_text('old');clock=[0]
  refresh=CatalogRefresh(path,clock=lambda:clock[0],fetch=lambda name,limit:release if name==pub.RELEASE else raw+b'broken')
  with self.assertRaises(ValueError):refresh.sync()
  self.assertEqual(path.read_text(),'old');clock[0]+=301
  refresh.fetch=lambda name,limit:release if name==pub.RELEASE else raw
  self.assertTrue(refresh.sync());self.assertEqual(path.read_bytes(),raw);self.assertFalse(refresh.sync())
 def test_invalid_catalog_rows_rejected(self):
  for raw in [b'[]',b'{}',b'[{"code":"../secret"}]']:
   with self.assertRaises(ValueError):CatalogRefresh.validate(raw)
if __name__=='__main__':unittest.main()
