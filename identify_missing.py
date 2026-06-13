import csv
import re
from difflib import SequenceMatcher

# Load Fyers Mapping
fyers_mapping = {}
with open('NSE_CM.csv', 'r') as f:
    reader = csv.reader(f)
    for row in reader:
        if len(row) > 9:
            sym = row[9].replace('NSE:', '').replace('-EQ', '')
            fyers_mapping[sym] = row[1].upper()

# Load universe symbols
from backend.universe import FO_UNIVERSE_NS
universe_symbols = [s.replace('.NS', '') for s in FO_UNIVERSE_NS]

# Load Markdown names
md_names = []
with open('Kotak_5x_MIS_Stocks.md', 'r') as f:
    for line in f:
        if line.startswith('|') and 'NSE' in line:
            parts = line.split('|')
            if len(parts) > 2:
                md_names.append(parts[1].strip().upper())

def tokenize(name):
    words = re.findall(r'[A-Z0-9]+', name)
    stop = {'LTD', 'LIMITED', 'COMPANY', 'THE', 'IND', 'INDUSTRIES', 'SERVICES', 'SERV'}
    return [w for w in words if w not in stop]

missing = []
for sym in universe_symbols:
    fyers_name = fyers_mapping.get(sym, sym)
    
    found = False
    f_words = tokenize(fyers_name)
    f_sig = "".join(f_words[:2]) if len(f_words) >= 2 else "".join(f_words)
    
    for m in md_names:
        m_words = tokenize(m)
        m_sig = "".join(m_words[:2]) if len(m_words) >= 2 else "".join(m_words)
        
        # Match if the first two meaningful words exactly match
        if f_sig and m_sig and (f_sig in m_sig or m_sig in f_sig):
            found = True
            break
            
        # Fallback to pure string match without spaces
        if fyers_name.replace(' ','') in m.replace(' ','') or m.replace(' ','') in fyers_name.replace(' ',''):
            found = True
            break
            
    if not found:
        missing.append(sym + ".NS")

print(f"Total missing from Kotak MIS list: {len(missing)}")
for m in missing:
    print(m)
