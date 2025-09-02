import hvac
import os
 
 
VAULT_ADDR = "http://localhost:8200"
VAULT_TOKEN = "mytoken"  
 
client = hvac.Client(url=VAULT_ADDR, token=VAULT_TOKEN)
 
if not client.is_authenticated():
    raise Exception("Vault authentication failed")
 
secret = client.secrets.kv.v2.read_secret_version(
    mount_point="kv",
    path="myapp/quakedb"
)
 
creds = secret["data"]["data"]
 
#print(creds['data'])
'''for k, v in creds.items():
    print(f"{k}: {v}")
'''

db_connection_str = creds.get('DB_CONNECT_STR')
api_url = creds.get('API_URL')

print(db_connection_str, api_url)