"""0/1, k-best exact costs for each packet quantity. Immutable masks prevent reuse."""
from decimal import Decimal,ROUND_HALF_UP
from heapq import merge
from itertools import islice

def rounded(n):return int(Decimal(n).quantize(Decimal('1'),rounding=ROUND_HALF_UP))
def optimize(items,target,unit):
 if type(target)!=int or not 1<=target<=20000:raise ValueError('Indica entre 1 y 20.000 sobres.')
 price=Decimal(str(unit))
 if not price.is_finite() or not Decimal('0.0001')<=price<=1000 or price.as_tuple().exponent < -4:raise ValueError('Precio por sobre no válido (hasta cuatro decimales).')
 if len(items)>500 or len({i['code'] for i in items})!=len(items):raise ValueError('Inventario demasiado grande o duplicado.')
 if not items:return []
 if any(type(i['packets'])!=int or i['packets']<=0 or type(i['cost'])!=int or i['cost']<0 for i in items):raise ValueError('Revisa sobres y costes de los pallets.')
 minimum=(target*90+99)//100;limit=min(sum(i['packets'] for i in items),target*110//100)
 # Four cheapest distinct subsets per quantity suffice for the global top four.
 dp=[None]*(limit+1);dp[0]=[(0,0)];reach=0
 for ix,item in enumerate(items):
  n=item['packets'];cost=item['cost'];bit=1<<ix
  for qty in range(min(reach,limit-n),-1,-1):
   source=dp[qty]
   if source:
    added=[(v+cost,mask|bit) for v,mask in source]
    dp[qty+n]=list(islice(merge(dp[qty+n] or [],added),4))
  reach=min(limit,reach+n)
 candidates=[]
 for qty in range(minimum,limit+1):
  total=rounded(price*qty*100)
  for cost,mask in dp[qty] or []:
   if total>cost:candidates.append((-(total-cost),abs(qty-target),cost,mask,qty,total))
 selected=sorted(candidates)[:4]
 result=[]
 for group,rows in [('profit',selected)]:
  for _,_,cost,mask,qty,total in rows:
   chosen=[dict(i) for ix,i in enumerate(items) if mask & (1<<ix)]
   # Allocate net cents proportionally to packets, with exact residual distribution.
   allocations=[total*i['packets']//qty for i in chosen]
   remainders=sorted(range(len(chosen)),key=lambda ix:(-(total*chosen[ix]['packets']%qty),chosen[ix]['code']))
   for ix in remainders[:total-sum(allocations)]:allocations[ix]+=1
   for i,amount in zip(chosen,allocations):i['price']=amount
   result.append({'index':len(result),'group':group,'items':chosen,'packets':qty,'quantity_difference':qty-target,'unit_price':str(Decimal(total)/qty/100),'price_difference_percent':str((Decimal(total)/qty/100/price-1)*100),'net':total,'cost':cost,'profit':total-cost,'pvp':sum(i.get('pvp',0) for i in chosen)})
 return result
