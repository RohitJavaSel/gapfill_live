import time
import json
from backend.universe import get_active_universe
from backend.account_pool import get_pool
import dotenv

def main():
    dotenv.load_dotenv()
    print("Checking MIS margins for all symbols in the universe...")
    
    pool = get_pool()
    login_res = pool.login_kotak()
    print(f"Login result: {login_res}")
    
    k_client = pool.get_execution_client()
    if not k_client or not k_client.is_authenticated():
        print("Kotak client is not authenticated. Please ensure the bot is logged in.")
        return

    # Let's get the neo api client object directly
    api = k_client._client
    
    results = []
    
    # Call scrip_master ONCE outside the loop!
    try:
        api.scrip_master(exchange_segment="nse_cm")
    except Exception as e:
        print(f"Failed to load scrip master: {e}")
        
    for symbol in get_active_universe():
        ts = symbol.replace('.NS', '') + '-EQ'
        print(f"Checking {ts}...")
        try:
            # Since scrip_master returns a massive csv, neo api actually provides search_scrip
            search_res = api.search_scrip(exchange_segment="nse_cm", symbol=ts)
            
            if not search_res or not isinstance(search_res, list) or len(search_res) == 0:
                print(f"  Could not find instrument info for {ts}")
                continue
                
            token = search_res[0].get('pTrdSymbol') # sometimes token is pSymbol, or pTrdSymbol
            # Wait, let's just try using margin_required directly
            margin_info = api.margin_required(
                exchange_segment="nse_cm",
                price="100.00", # Dummy price
                order_type="L",
                product="MIS",
                quantity="10",
                instrument_token=search_res[0].get('pSymbol', ''),
                transaction_type="B"
            )
            
            # Print the raw margin info to understand the response
            res_str = f"  {ts} Margin Response: {margin_info}"
            print(res_str, flush=True)
            results.append(res_str)
            with open("margin_output.txt", "a") as f:
                f.write(res_str + "\n")
            
        except Exception as e:
            res_str = f"  Error checking {ts}: {e}"
            print(res_str, flush=True)
            with open("margin_output.txt", "a") as f:
                f.write(res_str + "\n")
            
        time.sleep(0.2)
        
    print("Finished checking all symbols.", flush=True)

if __name__ == '__main__':
    main()
