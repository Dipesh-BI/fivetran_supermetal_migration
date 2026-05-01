import json
from snowflake import connector
 
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization

def snf_keypair_conn(snf_creds):
    try : 
        p_key = serialization.load_pem_private_key(
            str.encode(snf_creds["rsa_key"]),
            password=None,
            backend=default_backend(),
        )
        pkb = p_key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        conn = connector.connect(
                    user=snf_creds["SF_USER"],
                    account=snf_creds["SF_ACCOUNT"],
                    private_key=pkb,
                    database = snf_creds["DB"],
                    schema = snf_creds["SCHEMA"],
                    warehouse = snf_creds["BI_WH"],
                    role=snf_creds["ROLE"]
                )
        return conn
    except Exception as e:
        raise RuntimeError("Snowflake Connection Failed")

# --------------- Connect to CSPL account ------------------------
print('Connecting with CSPL Snowflake account!')
with open("cspl_admin_creds.json", 'r') as f:
    snf_creds = json.load(f)

cspl_conn = snf_keypair_conn(snf_creds)
# print(cspl_conn.warehouse)
cspl_cur = cspl_conn.cursor()

# try:
#     cspl_cur.execute("SELECT current_account()")
#     one_row = cspl_cur.fetchone()
#     print(one_row[0])
# finally:
#     cspl_cur.close()
# cspl_conn.close()

# --------------- Connect to CFSPL account ------------------------
print('Connecting with CFSPL Snowflake account!')
with open("cfspl_admin_creds.json", 'r') as f:
    snf_creds = json.load(f)

cfspl_conn = snf_keypair_conn(snf_creds)
cfspl_cur = cfspl_conn.cursor()
# try:
#     cfspl_cur.execute("SELECT current_account()")
#     one_row = cfspl_cur.fetchone()
#     print(one_row[0])
# finally:
#     cfspl_cur.close()
# cfspl_conn.close()


# --------------- Connect to CAPL account ------------------------
print('Connecting with CAPL Snowflake account!')
with open("capl_admin_creds.json", 'r') as f:
    snf_creds = json.load(f)

capl_conn = snf_keypair_conn(snf_creds)
capl_cur = capl_conn.cursor()
# try:
#     capl_cur.execute("SELECT current_account()")
#     one_row = capl_cur.fetchone()
#     print(one_row[0])
# finally:
#     capl_cur.close()
# capl_conn.close()

# --------------- Connect to CISPL account ------------------------
# print('Connecting with CISPL Snowflake account!')
# with open("cispl_admin_creds.json", 'r') as f:
#     snf_creds = json.load(f)

# cispl_conn = snf_keypair_conn(snf_creds)
# cispl_cur = cispl_conn.cursor()
# try:
#     cispl_cur.execute("SELECT current_account()")
#     one_row = cispl_cur.fetchone()
#     print(one_row[0])
# finally:
#     cispl_cur.close()
# cispl_conn.close()
