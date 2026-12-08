from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python_operator import PythonOperator
from airflow.providers.amazon.aws.operators.step_function import StepFunctionStartExecutionOperator
from airflow.utils.dates import days_ago
from datetime import timezone, timedelta 
from airflow.models import Variable
from airflow.models.param import Param
from airflow.providers.amazon.aws.hooks.redshift_sql import RedshiftSQLHook

#to execute nonprod step function
from airflow.providers.amazon.aws.operators.step_function import (
    StepFunctionStartExecutionOperator
)

import boto3
import json
import os
import oracledb
import datetime
import pendulum
import requests

DAG_ID = os.path.basename(__file__).replace(".py", "")
REDSHIFT_CONN_ID = "redshift_conn"

def get_trn_date(**kwargs):
   
    manual_date = kwargs.get('params', {}).get('manual_trn_date')
    
    if manual_date:
        if isinstance(manual_date, datetime.date):
            trn_date_obj = manual_date
        else:
            # Convert 'YYYY-MM-DD' string to date object
            trn_date_obj = datetime.datetime.strptime(str(manual_date), '%Y-%m-%d').date()
        print(f"MANUAL INPUT DETECTED: {trn_date_obj}")
    else:
        mmt_now = pendulum.now("Asia/Yangon")
        trn_date_obj = (mmt_now - timedelta(days=1)).date()
        print(f"AUTOMATIC MMT YESTERDAY: {trn_date_obj}")
        
    return trn_date_obj

def check_target_task(task_id, kwargs):
    dag_run_conf = kwargs.get('dag_run').conf if kwargs.get('dag_run') else {}
    target = dag_run_conf.get('target_task') or kwargs.get('params', {}).get('target_task', 'ALL')
    
    if target != 'ALL' and target != task_id:
        # This tells Airflow to explicitly mark this task as SKIPPED in the UI
        raise AirflowSkipException(f"Skipping task '{task_id}' because target_task is '{target}'")
    
    print(f"Executing task '{task_id}' as it matches target '{target}'")
    return True

# Teams Notifications
# -----------------------
def notify_teams(message): 
    webhook_url = Variable.get("teams_webhook_secrect")
    
    # The new Adaptive Card JSON payload format required by Workflows
    payload = {
        "type": "message",
        "attachments": [
            {
                "contentType": "application/vnd.microsoft.card.adaptive",
                "content": {
                    "type": "AdaptiveCard",
                    "body": [
                        {
                            "type": "TextBlock",
                            "text": str(message),
                            "wrap": True
                        }
                    ],
                    "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                    "version": "1.4"
                }
            }
        ]
    }
    
    response = requests.post(webhook_url, json=payload)
    
    if response.status_code not in [200, 202]:
        raise ValueError(
            f"Teams workflow webhook failed {response.status_code}: {response.text}"
        )

def dag_completion_alert(context):

    dag_run = context["dag_run"]
    exec_date_utc = context["execution_date"]
    mmt = pendulum.timezone("Asia/Yangon")
    exec_date_mmt = exec_date_utc.in_timezone(mmt)

    task_instances = dag_run.get_task_instances()
    success_tasks = [ti.task_id for ti in task_instances if ti.state == "success"]
    failed_tasks = [ti.task_id for ti in task_instances if ti.state == "failed"]

    message = (
        f"*Airflow DAG Completed*\n"
        f"*DAG Name:* {dag_run.dag_id}\n"
        f"*Execution Date (MMT):* {exec_date_mmt.strftime('%Y-%m-%d %H:%M:%S')}\n"

    )

    for t in success_tasks:
        message += f"✅ Succeeded | {t}\n"

    # Add failed tasks
    for t in failed_tasks:
        message += f"❌ Failed | {t}\n"

    notify_teams(message)

def sp_trans_party_agent_ref(**kwargs):
    if not check_target_task("sp_trans_party_agent_ref", kwargs): return
    trn_date = get_trn_date(**kwargs)
    print(f"Transaction Date: {trn_date}")
    print("Type of trn date", type(trn_date))
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.USP_LOAD_TRANS_PARTYAGENTREF...", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_TRANS_PARTYAGENTREF", [trn_date])
        print("USP_LOAD_TRANS_PARTYAGENTREF is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_send_money(**kwargs):
    if not check_target_task("sp_send_money", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PRC_SEND_MONEY...", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_SEND_MONEY",[trn_date])
        print("PRC_SEND_MONEY is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_receive_money(**kwargs):
    if not check_target_task("sp_receive_money", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PRC_RECEIVE_MONEY...", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_RECEIVE_MONEY",[trn_date])
        print("PRC_RECEIVE_MONEY is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_billcollect(**kwargs):
    if not check_target_task("sp_billcollect", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PRC_BILLCOLLECT...", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_BILLCOLLECT",[trn_date])
        print("PRC_BILLCOLLECT is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_onbillcollect(**kwargs):
    if not check_target_task("sp_onbillcollect", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PRC_ONLINE_BILLCOLLECT...", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_ONLINE_BILLCOLLECT",[trn_date])
        print("PRC_ONLINE_BILLCOLLECT is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_airtime_omo(**kwargs):
    if not check_target_task("sp_airtime_omo", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_AIRTIME_OMO", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_AIRTIME_OMO",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_AIRTIME_OMO is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version 

def sp_cashin(**kwargs):
    if not check_target_task("sp_cashin", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASHIN", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASHIN",[trn_date])
        print("PRC_CASHIN is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_cashout(**kwargs):
    if not check_target_task("sp_cashout", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASHOUT", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASHOUT",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_CASHOUT is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_cashinIR(**kwargs):
    if not check_target_task("sp_cashinIR", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASHIN_IR", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASHIN_IR",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_CASHIN_IR is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_cashinMPU(**kwargs):
    if not check_target_task("sp_cashinMPU", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASHIN_MPU", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASHIN_MPU",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_CASHIN_MPU is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_cashinYOMA(**kwargs):
    if not check_target_task("sp_cashinYOMA", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASHIN_YOMA", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASHIN_YOMA",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_CASHIN_YOMA is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_modify_account(**kwargs):
    if not check_target_task("sp_modify_account", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_MODIFY_ACCOUNT", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_MODIFY_ACCOUNT",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_MODIFY_ACCOUNT is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_register_pin(**kwargs):
    if not check_target_task("sp_register_pin", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_REGISTER_PIN", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_REGISTER_PIN",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_REGISTER_PIN is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version    

"""def sp_pos_hierachy(**kwargs):
    if not check_target_task("sp_pos_hierachy", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_POS_HIERARCHY", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_POS_HIERARCHY",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_POS_HIERARCHY is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

"""

def sp_admin_trans(**kwargs):
    if not check_target_task("sp_admin_trans", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_ADMIN_TRANS", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_ADMIN_TRANS",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_ADMIN_TRANS is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_admin_trans_adj(**kwargs):
    if not check_target_task("sp_admin_trans_adj", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_ADMIN_TRANS_ADJ", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_ADMIN_TRANS_ADJ",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_ADMIN_TRANS_ADJ is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_instant_cashback(**kwargs):
    if not check_target_task("sp_instant_cashback", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_INSTANT_CASHBACK", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_INSTANT_CASHBACK",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_INSTANT_CASHBACK is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_transfer_inout_yoma(**kwargs):
    if not check_target_task("sp_transfer_inout_yoma", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_TRANSFER_INOUT_YOMA", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_TRANSFER_INOUT_YOMA",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_TRANSFER_INOUT_YOMA is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_transfer_inout_cb(**kwargs):
    if not check_target_task("sp_transfer_inout_cb", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_TRANSFER_INOUT_CB", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_TRANSFER_INOUT_CB",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_TRANSFER_INOUT_CB is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_qr_transactions(**kwargs):
    if not check_target_task("sp_qr_transactions", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_QR_TRANSACTIONS", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_QR_TRANSACTIONS",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_QR_TRANSACTIONS is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version  

def sp_refund_copon(**kwargs):
    if not check_target_task("sp_refund_copon", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_REFUND_COUPON", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_REFUND_COUPON",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_REFUND_COUPON is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version  

"""def sp_otc_adjust(**kwargs):
    if not check_target_task("sp_otc_adjust", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_OTC_ADJUST", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_OTC_ADJUST",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_OTC_ADJUST is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version


def sp_trans_party_comm(**kwargs):
    if not check_target_task("sp_trans_party_comm", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_TRANS_PARTY_COMM", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_TRANS_PARTY_COMM",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_TRANS_PARTY_COMM is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version"""

def sp_agent_group_map(**kwargs):
    if not check_target_task("sp_agent_group_map", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_AGENT_GROUP_MAP", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_AGENT_GROUP_MAP")
        print("PKG_ALL_TRANSACTIONS.PRC_AGENT_GROUP_MAP is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_account_balance12(**kwargs):
    if not check_target_task("sp_account_balance12", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_ACCOUNT_BALANCE_12", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_ACCOUNT_BALANCE_12")
        print("BIUSER.PKG_ALL_TRANSACTIONS.PRC_ACCOUNT_BALANCE_12 is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_agent_consumed_balance(**kwargs):
    if not check_target_task("sp_agent_consumed_balance", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_AGENT_CONSUMED_BALANCE", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_AGENT_CONSUMED_BALANCE")
        print("BIUSER.PKG_ALL_TRANSACTIONS.PRC_AGENT_CONSUMED_BALANCE is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version    

def sp_account(**kwargs):
    if not check_target_task("sp_account", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_ACCOUNT", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_ACCOUNT",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_ACCOUNT is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version 

"""def sp_block_unblock(**kwargs):
    if not check_target_task("sp_block_unblock", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_BLOCK_UNBLOCK", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_BLOCK_UNBLOCK",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_BLOCK_UNBLOCK is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_counter_details(**kwargs):
    if not check_target_task("sp_counter_details", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_COUNTER_DETAILS", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_COUNTER_DETAILS")
        print("PKG_ALL_TRANSACTIONS.PRC_COUNTER_DETAILS is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_yoma_cico(**kwargs):
    if not check_target_task("sp_yoma_cico", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_YOMA_CICO", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_YOMA_CICO",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_YOMA_CICO is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version"""
def sp_stg_mr_fullraw(**kwargs):
    if not check_target_task("sp_stg_mr_fullraw", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_STG_DWR_MR_FULL_RAW", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_STG_DWR_MR_FULL_RAW",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_STG_DWR_MR_FULL_RAW is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version    

def sp_cash_management_master(**kwargs):
    if not check_target_task("sp_cash_management_master", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASH_MANAGEMENT_MASTER", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_CASH_MANAGEMENT_MASTER",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_CASH_MANAGEMENT_MASTER is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

"""def sp_link_unlink_bank(**kwargs):
    if not check_target_task("sp_link_unlink_bank", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_LINK_UNLINK_BANK", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_LINK_UNLINK_BANK",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_LINK_UNLINK_BANK is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_reversal(**kwargs):
    if not check_target_task("sp_reversal", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_REVERSAL", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_REVERSAL",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_REVERSAL is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version  

def sp_reversal_fbc(**kwargs):
    if not check_target_task("sp_reversal_fbc", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_REVERSAL_FBC", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_REVERSAL_FBC",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_REVERSAL_FBC is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version  """

def sp_all_reversal(**kwargs):
    if not check_target_task("sp_all_reversal", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_ALL_REVERSAL", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_ALL_REVERSAL",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_ALL_REVERSAL is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_sendmoney_ir(**kwargs):
    if not check_target_task("sp_sendmoney_ir", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_SENDMONEY_IR", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_SENDMONEY_IR",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_SENDMONEY_IR is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version  

def sp_transfer(**kwargs):
    if not check_target_task("sp_transfer", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_TRANSFER", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_TRANSFER",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_TRANSFER is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version   

"""def sp_transferff(**kwargs):
    if not check_target_task("sp_transferff", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_TRANSFERFF", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_TRANSFERFF",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_TRANSFERFF is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version    

def sp_stg_ir_trans(**kwargs):
    if not check_target_task("sp_stg_ir_trans", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_STG_IR_TRANS", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_STG_IR_TRANS",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_STG_IR_TRANS is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_ir_trans(**kwargs):
    if not check_target_task("sp_ir_trans", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_IR_TRANS", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_IR_TRANS",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_IR_TRANS is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

def sp_city_poc(**kwargs):
    if not check_target_task("sp_city_poc", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_CITY_POC", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_CITY_POC",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_CITY_POC is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version """
    
def sp_qr_revemp_master(**kwargs):
    if not check_target_task("sp_qr_revemp_master", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PKG_ALL_TRANSACTIONS.PRC_QR_REVAMP_MASTER", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_QR_REVAMP_MASTER",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_QR_REVAMP_MASTER is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version    

def sp_all_trans(**kwargs):
    if not check_target_task("sp_all_trans", kwargs): return
    trn_date = get_trn_date(**kwargs)
    oracledb.init_oracle_client()
    version = oracledb.clientversion()
    print("oracledb.clientversion(): " + str(version))  
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("Executing BIUSER.PRC_ALL_TRANS...", end='')
        cursor.callproc("BIUSER.PKG_ALL_TRANSACTIONS.PRC_ALL_TRANS",[trn_date])
        print("PKG_ALL_TRANSACTIONS.PRC_ALL_TRANS is finish")
    except Exception as e:
        print(str(e))
        raise
    finally:
        if cursor:
            cursor.close()
        if connection:
            connection.close()

    return version

"""def sp_hierarchy(**kwargs):
    if not check_target_task("sp_hierarchy", kwargs): return
    trn_date = get_trn_date(**kwargs)
    print(f"📅 Transaction Date corporate_detail: {trn_date}")
    print("Type of trn date", type(trn_date))
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()

        cursor.callproc("PKG_COMBINE_PROCEDURES.PRC_HIERARCHY",[trn_date])
        print("PKG_COMBINE_PROCEDURES.PRC_HIERARCHY is finish")

    except Exception as e:
        print(f"❌ Error during Database operation: {str(e)}")
        raise
    finally:
        if cursor: cursor.close()
        if connection: connection.close()        

def sp_merchant_hierarchy(**kwargs):
    if not check_target_task("sp_merchant_hierarchy", kwargs): return
    trn_date = get_trn_date(**kwargs)
    print(f"📅 Transaction Date corporate_detail: {trn_date}")
    print("Type of trn date", type(trn_date))
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()

        cursor.callproc("PKG_COMBINE_PROCEDURES.PRC_MERCHANT_HIERARCHY",[trn_date])
        print("PKG_COMBINE_PROCEDURES.PRC_MERCHANT_HIERARCHY is finish")

    except Exception as e:
        print(f"❌ Error during Database operation: {str(e)}")
        raise
    finally:
        if cursor: cursor.close()
        if connection: connection.close()"""    

def get_credentials():
    """Fetch credentials from AWS Secrets Manager correctly."""
    secret_id = "airflow/connections/oracle_sitmfs"
    region_name = "ap-southeast-1"
    
    client = boto3.client("secretsmanager", region_name=region_name)
    response = client.get_secret_value(SecretId=secret_id)
    secret = json.loads(response["SecretString"])
    
    return {
        "user": secret["username"],
        "password": secret["password"], 
        "host": secret["host"],
        "port": int(secret["port"]), 
        "service_name": secret["dbname"]
    }

def get_connection():
    """Establish Oracle DB connection."""
    credentials = get_credentials()
    print("Connecting to Oracle DB...")
    return oracledb.connect(
        user=credentials["user"], 
        password=credentials["password"], 
        host=credentials['host'], 
        port=credentials['port'], 
        service_name=credentials['service_name']
    )
def log_task_directly_to_redshift(context):

    task_instance = context.get('task_instance')
    dag_id = context.get('dag').dag_id
    task_id = task_instance.task_id
    state = task_instance.state.upper() if task_instance.state else 'UNKNOWN'
    exception = context.get('exception')
    params = context.get('params', {})
    target_table = params.get('target_table', 'N/A')

    #raw_records = task_instance.xcom_pull(task_ids=task_id)
    records_processed = 0 #int(raw_records) if raw_records is not None and str(raw_records).isdigit() else 0

    trn_date_val = get_trn_date(**context)
    exec_time_val = pendulum.now("Asia/Yangon").strftime('%Y-%m-%d %H:%M:%S')
    
    error_type = type(exception).__name__ if exception else 'NONE'
    error_message = str(exception) if exception else 'Task executed successfully.'

    # Redshift SQL statement
    sql = """
        INSERT INTO airflow.pipeline_execution_logs 
        (data_date, execution_time, logged_at, source_system, pipeline_name, task_or_step_name, target_table, records_processed, status, error_type, error_message)
        VALUES (
            TO_DATE(%s, 'YYYY-MM-DD'),
            TO_TIMESTAMP(%s, 'YYYY-MM-DD HH24:MI:SS'), 
            CONVERT_TIMEZONE('UTC', 'Asia/Yangon', GETDATE()), 
            %s, 
            %s, 
            %s, 
            %s, 
            %s, 
            %s, 
            %s, 
            %s
        );
    """

    parameters = (
        str(trn_date_val)[:10],           # 1. data_date
        str(exec_time_val),               # 2. execution_time
        'ORACLE_PROCEDURE',               # 3. source_system
        str(dag_id),                      # 4. pipeline_name
        str(task_id),                     # 5. task_or_step_name
        str(target_table),                # 6. target_table
        int(records_processed),           # 7. records_processed
        str(state),                       # 8. status
        str(error_type),                  # 9. error_type
        str(error_message)[:4000]         # 10. error_message
    )

    try:
        redshift_hook = RedshiftSQLHook(redshift_conn_id=REDSHIFT_CONN_ID)
        redshift_hook.run(sql, parameters=parameters)
        print(f"✅ Logged [{state}] status for {dag_id}.{task_id} directly to Redshift.")
    except Exception as e:
        print(f"⚠️ Failed to write log directly to Redshift for {dag_id}.{task_id}: {str(e)}")
        
default_args = {
    "owner": "ZinBo",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    #"on_success_callback": log_task_directly_to_redshift,
    #"on_failure_callback": log_task_directly_to_redshift,
}        

with DAG(dag_id=DAG_ID, 
        schedule_interval= '0 6 * * *', 
        catchup=False, 
        default_args=default_args, 
        start_date=pendulum.datetime(2026, 12, 2, tz="Asia/Yangon"),
        tags=["all base tables", "etl"],
        params={
        "manual_trn_date": Param(
            str((pendulum.now("Asia/Yangon") - timedelta(days=1)).date()), 
            type=["null", "string"], 
            format="date", 
            description="Select date (YYYY-MM-DD). Default is Day-1 (Yesterday)."
        )} ,
        user_defined_macros={"get_trn_date": get_trn_date},
        #"target_task": Param(
        #   "ALL", 
        #  type="string", 
        #  description="Fill the task_id you want to target, or leave as ALL.")},
        render_template_as_native_obj=True, 
       # dagrun_timeout=timedelta(hours=3),
        #max_active_tasks=50,
        on_failure_callback=dag_completion_alert,
        on_success_callback=dag_completion_alert) as dag:


    sp_trans_party_agent_ref = PythonOperator(
        task_id="sp_trans_party_agent_ref",
        python_callable=sp_trans_party_agent_ref,
        params={
            'target_table': 'BASE_TRANS_PARTYAGENTREF',
            'procedure_name': 'USP_LOAD_TRANS_PARTYAGENTREF'
            }
    )

    sp_send_money = PythonOperator(
        task_id="sp_send_money",
        python_callable=sp_send_money,
        provide_context=True 
    )

    sp_receive_money = PythonOperator(
        task_id="sp_receive_money",
        python_callable=sp_receive_money,
        provide_context=True 
    )

    sp_billcollect = PythonOperator(
        task_id="sp_billcollect",
        python_callable=sp_billcollect,
        provide_context=True 
    )
    sp_onbillcollect = PythonOperator(
        task_id="sp_onbillcollect",
        python_callable=sp_onbillcollect,
        provide_context=True 
    )
    sp_airtime_omo = PythonOperator(
        task_id="sp_airtime_omo",
        python_callable=sp_airtime_omo,
        provide_context=True 
    )
    sp_cashin = PythonOperator(
        task_id="sp_cashin",
        python_callable=sp_cashin,
        provide_context=True 
    )
    sp_cashout = PythonOperator(
        task_id="sp_cashout",
        python_callable=sp_cashout,
        provide_context=True 
    )
    sp_cashinIR = PythonOperator(
        task_id="sp_cashinIR",
        python_callable=sp_cashinIR,
        provide_context=True 
    )
    sp_cashinMPU = PythonOperator(
        task_id="sp_cashinMPU",
        python_callable=sp_cashinMPU,
        provide_context=True 
    )
    sp_cashinYOMA = PythonOperator(
        task_id="sp_cashinYOMA",
        python_callable=sp_cashinYOMA,
        provide_context=True 
    )

    sp_all_trans = PythonOperator(
        task_id="sp_all_trans",
        python_callable=sp_all_trans,
        provide_context=True 
    )
    sp_modify_account = PythonOperator(
        task_id="sp_modify_account",
        python_callable=sp_modify_account,
        provide_context=True 
    )
    """sp_pos_hierachy = PythonOperator(
        task_id="sp_pos_hierachy",
        python_callable=sp_pos_hierachy,
        provide_context=True 
    )"""
    sp_register_pin = PythonOperator(
        task_id="sp_register_pin",
        python_callable=sp_register_pin,
        provide_context=True 
    )
    sp_admin_trans = PythonOperator(
        task_id="sp_admin_trans",
        python_callable=sp_admin_trans,
        provide_context=True 
    )
    sp_admin_trans_adj = PythonOperator(
        task_id="sp_admin_trans_adj",
        python_callable=sp_admin_trans_adj,
        provide_context=True 
    )
    sp_instant_cashback = PythonOperator(
        task_id="sp_instant_cashback",
        python_callable=sp_instant_cashback,
        provide_context=True 
    )
    sp_transfer_inout_yoma = PythonOperator(
        task_id="sp_transfer_inout_yoma",
        python_callable=sp_transfer_inout_yoma,
        provide_context=True 
    )
    sp_transfer_inout_cb = PythonOperator(
        task_id="sp_transfer_inout_cb",
        python_callable=sp_transfer_inout_cb,
        provide_context=True 
    )
    sp_qr_transactions = PythonOperator(
        task_id="sp_qr_transactions",
        python_callable=sp_qr_transactions,
        provide_context=True 
    )
    sp_refund_copon = PythonOperator(
        task_id="sp_refund_copon",
        python_callable=sp_refund_copon,
        provide_context=True 
    )

    """sp_otc_adjust = PythonOperator(
        task_id="sp_otc_adjust",
        python_callable=sp_otc_adjust,
        provide_context=True 
    )
    
    sp_trans_party_comm = PythonOperator(
        task_id="sp_trans_party_comm",
        python_callable=sp_trans_party_comm,
        provide_context=True 
    )"""
    sp_agent_group_map = PythonOperator(
        task_id="sp_agent_group_map",
        python_callable=sp_agent_group_map,
        provide_context=True
    )
    sp_account_balance12 = PythonOperator(
        task_id="sp_account_balance12",
        python_callable=sp_account_balance12,
        provide_context=True
    )
    sp_agent_consumed_balance = PythonOperator(
        task_id="sp_agent_consumed_balance",
        python_callable=sp_agent_consumed_balance,
        provide_context=True
    )
    sp_account = PythonOperator(
        task_id="sp_account",
        python_callable=sp_account,
        provide_context=True
    )
    """sp_block_unblock = PythonOperator(
        task_id="sp_block_unblock",
        python_callable=sp_block_unblock,
        provide_context=True 
    )
    sp_counter_details = PythonOperator(
        task_id="sp_counter_details",
        python_callable=sp_counter_details,
        provide_context=True 
    )
    sp_yoma_cico = PythonOperator(
        task_id="sp_yoma_cico",
        python_callable=sp_yoma_cico,
        provide_context=True 
    )"""
    sp_stg_mr_fullraw = PythonOperator(
        task_id="sp_stg_mr_fullraw",
        python_callable=sp_stg_mr_fullraw,
        provide_context=True
    )
    sp_cash_management_master = PythonOperator(
        task_id="sp_cash_management_master",
        python_callable=sp_cash_management_master,
        provide_context=True 
    )
    """sp_link_unlink_bank = PythonOperator(
        task_id="sp_link_unlink_bank",
        python_callable=sp_link_unlink_bank,
        provide_context=True 
    )
    sp_reversal = PythonOperator(
        task_id="sp_reversal",
        python_callable=sp_reversal,
        provide_context=True 
    )"""
    """sp_reversal_fbc = PythonOperator(
        task_id="sp_reversal_fbc",
        python_callable=sp_reversal_fbc,
        provide_context=True 
    )"""
    sp_all_reversal = PythonOperator(
        task_id="sp_all_reversal",
        python_callable=sp_all_reversal,
        provide_context=True 
    )
    sp_sendmoney_ir = PythonOperator(
        task_id="sp_sendmoney_ir",
        python_callable=sp_sendmoney_ir,
        provide_context=True 
    )
    sp_transfer = PythonOperator(
        task_id="sp_transfer",
        python_callable=sp_transfer,
        provide_context=True 
    )
    """sp_transferff = PythonOperator(
        task_id="sp_transferff",
        python_callable=sp_transferff,
        provide_context=True 
    )"""
    """sp_stg_ir_trans = PythonOperator(
        task_id="sp_stg_ir_trans",
        python_callable=sp_stg_ir_trans,
        provide_context=True
    )
    sp_ir_trans = PythonOperator(
        task_id="sp_ir_trans",
        python_callable=sp_ir_trans,
        provide_context=True
    )
    
    sp_city_poc = PythonOperator(
        task_id="sp_city_poc",
        python_callable=sp_city_poc,
        provide_context=True 
    )
    sp_hierarchy = PythonOperator(
        task_id="sp_hierarchy",
        python_callable=sp_hierarchy,
        provide_context=True
    )
    sp_merchant_hierarchy = PythonOperator(
        task_id="sp_merchant_hierarchy",
        python_callable=sp_merchant_hierarchy,
        provide_context=True
    )"""
    sp_qr_revemp_master = PythonOperator(
        task_id="sp_qr_revemp_master",
        python_callable=sp_qr_revemp_master,
        provide_context=True 
    )
    # trigger_step_function = StepFunctionStartExecutionOperator(
    #     task_id="trigger_aws_step_function",
    #     state_machine_arn="arn:aws:states:ap-southeast-1:070993037517:stateMachine:customer-point-mfs-base-etl",
    #     state_machine_input={"process_date": "{{ get_trn_date(params=params).isoformat() }}"},
    #     aws_conn_id="aws_default"
    # )
    trigger_step_function = StepFunctionStartExecutionOperator(
    task_id="trigger_aws_step_function",
    state_machine_arn="arn:aws:states:ap-southeast-1:070993037517:stateMachine:customer-point-main-etl",
    state_machine_input={"process_date": "{{ get_trn_date(params=params).isoformat() }}"},
    aws_conn_id="aws_stepfunctions_cross_account",
    region_name="ap-southeast-1"
)
sp_trans_party_agent_ref >> [sp_send_money,sp_receive_money,
                                 sp_billcollect,sp_onbillcollect,sp_airtime_omo,sp_cashin,sp_cashout,
				                 sp_cashinIR,sp_cashinMPU,sp_cashinYOMA,
                                 sp_admin_trans,sp_admin_trans_adj,sp_transfer_inout_yoma,
				                 sp_transfer_inout_cb,sp_sendmoney_ir,sp_transfer] >> sp_all_trans

    
[sp_agent_group_map,sp_account_balance12,sp_agent_consumed_balance] >> sp_account 
[sp_stg_mr_fullraw,sp_cash_management_master,sp_instant_cashback,sp_modify_account,sp_register_pin,sp_refund_copon,sp_qr_revemp_master]
sp_qr_transactions >> sp_all_reversal

sp_account >> trigger_step_function 
sp_all_reversal >> trigger_step_function
sp_all_trans >> trigger_step_function
    
"""sp_trans_party_agent_ref >> [sp_send_money,sp_receive_money,
                                 sp_billcollect,sp_onbillcollect,sp_airtime_omo,sp_cashin,sp_cashout,
				                 sp_cashinIR,sp_cashinMPU,sp_cashinYOMA,sp_modify_account,
                                 sp_pos_hierachy,sp_register_pin,sp_admin_trans,sp_admin_trans_adj,
                                 sp_instant_cashback,sp_transfer_inout_yoma,
				                 sp_transfer_inout_cb,sp_otc_adjust,
				                 sp_refund_copon,sp_trans_party_comm,sp_block_unblock,
                                 sp_yoma_cico,sp_cash_management_master,sp_link_unlink_bank,
                                 sp_sendmoney_ir,sp_transfer,sp_transferff,
                                 sp_qr_revemp_master,
                                 sp_city_poc,sp_counter_details] >> sp_all_trans
    
[sp_agent_group_map,sp_account_balance12,sp_agent_consumed_balance] >> sp_account
sp_qr_transactions >> [sp_reversal,sp_reversal_fbc,sp_all_reversal]
sp_stg_ir_trans >> sp_ir_trans
sp_stg_mr_fullraw
[sp_hierarchy,sp_merchant_hierarchy]""" 

