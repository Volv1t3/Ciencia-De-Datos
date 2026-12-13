import json, snowflake.connector
env = {}
for line in open('/home/fteran/Ciencia-De-Datos-grupo/src/main/psets/pset_3/.env'):
    line = line.strip()
    if line and not line.startswith('#') and '=' in line:
        k, v = line.split('=', 1); env[k.strip()] = v.strip().strip('"').strip("'")
cn = snowflake.connector.connect(account=env['SNOWFLAKE_ACCOUNT'], user=env['SNOWFLAKE_USER'], password=env['SNOWFLAKE_PASSWORD'],
                                 role=env.get('SNOWFLAKE_ROLE'), warehouse=env.get('SNOWFLAKE_WAREHOUSE'))
cur = cn.cursor()
for table in ('WXVGCFK_QF18928_S_CDATOS_PSET2_SNOWFLAKE_SHARE_1792893424527.S_CDATOS_PSET2_OBT.OBT_MC1_RN',
              'S_CDATOS_PSET2.S_CDATOS_PSET2_OBT.OBT_MC1_RN'):
    try:
        cur.execute(f"""SELECT SSD_KEY FROM {table} WHERE OBSERVATION_DATE BETWEEN '2019-11-01'::DATE AND '2019-11-30'::DATE
                        GROUP BY SSD_KEY ORDER BY SHA2(SSD_KEY,256), SSD_KEY LIMIT 2048""")
        keys = [r[0] for r in cur.fetchall()]
        cur.execute(f"""SELECT COUNT(*) FROM {table} WHERE OBSERVATION_DATE BETWEEN '2019-11-01' AND '2019-11-04'
                        AND SSD_KEY IN (SELECT value::string FROM TABLE(FLATTEN(INPUT=>PARSE_JSON(%s))))""", (json.dumps(keys),))
        print('tabla', table.split('.')[0][:20], 'claves', len(keys), 'filas lote1', cur.fetchone()[0])
        json.dump(keys, open('/home/fteran/cohorte_2048.json', 'w')); break
    except Exception as e:
        print('fallo', table.split('.')[0][:20], type(e).__name__, str(e)[:150])
