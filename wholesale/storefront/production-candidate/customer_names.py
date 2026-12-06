"""Separate editable account identity from the compatible full display name."""
import json,re,unicodedata

def title(value):
 return ' '.join(value.strip().split()).title()

def init(c):
 c.execute('CREATE TABLE IF NOT EXISTS customer_names(user_id TEXT PRIMARY KEY REFERENCES users(id),first_name TEXT NOT NULL,surname TEXT NOT NULL)')

def read(c,u):
 row=c.execute('SELECT first_name,surname FROM customer_names WHERE user_id=?',(u['id'],)).fetchone()
 return dict(row) if row else {'first_name':u['name'],'surname':''}

def clean(first,surname=''):
 from commerce import require
 require(isinstance(first,str) and 2<=len(first.strip())<=160,'Indica el nombre (2–160 caracteres).')
 require(isinstance(surname,str) and len(surname.strip())<=160,'Revisa los apellidos (máximo 160 caracteres).')
 first,surname=title(first),title(surname)
 require(len((first+' '+surname).strip())<=160,'El nombre y los apellidos no pueden superar 160 caracteres.')
 return {'first_name':first,'surname':surname}

def write(c,uid,value):
 c.execute('INSERT INTO customer_names VALUES (?,?,?) ON CONFLICT(user_id) DO UPDATE SET first_name=excluded.first_name,surname=excluded.surname',(uid,value['first_name'],value['surname']))
 c.execute('UPDATE users SET name=? WHERE id=?',(' '.join(v for v in value.values() if v),uid))

def normalize_profile(value):
 result=dict(value)
 for k in ('name','recipient','address','city'):
  if isinstance(result.get(k),str):result[k]=title(result[k])
 return result

def _name_key(value):
 return ''.join(ch for ch in unicodedata.normalize('NFD',' '.join(value.split()).casefold()) if not unicodedata.combining(ch))

def normalize_overrides(overrides):
 """Explicit migration input; customer-specific rules are never embedded in code."""
 if overrides is None:return {}
 if not isinstance(overrides,dict):raise ValueError('Las reglas de nombres deben ser un objeto JSON.')
 result={}
 for source,parts in overrides.items():
  if not isinstance(source,str) or not source.strip() or not isinstance(parts,(list,tuple)) or len(parts)!=2:
   raise ValueError('Regla de nombre no válida.')
  key=_name_key(source)
  if key in result:raise ValueError('Regla de nombre duplicada tras normalización.')
  value=clean(*parts);result[key]=(value['first_name'],value['surname'])
 return result

def load_overrides(path):
 """Read reviewed migration data only when the caller supplies its path."""
 from pathlib import Path
 return normalize_overrides(json.loads(Path(path).read_text(encoding='utf-8')))

def infer(value,overrides=None):
 key=_name_key(value);approved=normalize_overrides(overrides)
 if key in approved:return clean(*approved[key])
 if re.search(r'\b(sl|s\.?l\.?|scvl|s\.?a\.?|slu|sociedad|cliente|administracion)\b',key):return clean(value)
 bits=value.split()
 return clean(bits[0],' '.join(bits[1:])) if len(bits)>1 else clean(value)

def migrate(c,stamp,overrides=None):
 """One-time, audited profile migration. Never rewrites order/invoice snapshots."""
 approved=normalize_overrides(overrides)
 init(c);counts={'customers':0,'split':0,'profiles':0}
 for u in c.execute("SELECT * FROM users WHERE role='customer'").fetchall():
  if c.execute('SELECT 1 FROM customer_names WHERE user_id=?',(u['id'],)).fetchone():continue
  value=infer(u['name'],approved);before={'name':u['name'],'profiles':{}};after={'identity':value,'profiles':{}}
  write(c,u['id'],value);counts['customers']+=1;counts['split']+=bool(value['surname'])
  for table,col in [('customer_contacts','user_id'),('billing_profiles','owner'),('shipping_profiles','owner')]:
   row=c.execute('SELECT payload FROM '+table+' WHERE '+col+'=?',(u['id'],)).fetchone()
   if not row:continue
   prior=json.loads(row[0]);updated=normalize_profile(prior)
   if updated!=prior:
    before['profiles'][table]=prior;after['profiles'][table]=updated
    c.execute('UPDATE '+table+' SET payload=? WHERE '+col+'=?',(json.dumps(updated,ensure_ascii=False),u['id']));counts['profiles']+=1
  c.execute('INSERT INTO audit(actor,action,target,detail,created) VALUES (?,?,?,?,?)',('system','customer_names_normalized',u['id'],json.dumps({'before':before,'after':after},ensure_ascii=False),stamp))
 return counts
