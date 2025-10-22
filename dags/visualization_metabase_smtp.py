from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import requests
import smtplib
from email.message import EmailMessage

# ======================
# CONFIG
# ======================
METABASE_URL = "http://localhost:3000"
MB_USER = "gauthamalva18@gmail.com"
MB_PASSWORD = "MSISAIRFLOW123"

RECIPIENTS = ["gauthamalva18@gmail.com"]
SMTP_SERVER = "smtp.gmail.com"
SMTP_PORT = 587
SMTP_USER = "msisairflow@gmail.com"
SMTP_PASS = "Vpk@1234"

# ======================
# FUNCTIONS
# ======================
def metabase_login():
    """Login to Metabase and return session ID"""
    res = requests.post(f"{METABASE_URL}/api/session", json={
        "username": MB_USER,
        "password": MB_PASSWORD
    })
    res.raise_for_status()
    session_id = res.json()["id"]
    print("✅ Logged into Metabase")
    return session_id


def get_postgres_db_id():
    """Fetch the Postgres DB ID dynamically"""
    session_id = metabase_login()
    headers = {"X-Metabase-Session": session_id}

    res = requests.get(f"{METABASE_URL}/api/database", headers=headers)
    res.raise_for_status()
    databases = res.json()

    for db in databases:
        if db["engine"] == "postgres" or db["name"].lower() == "airflow pipeline":
            print(f"✅ Found Postgres DB: {db['name']} with ID: {db['id']}")
            return db["id"]

    raise ValueError("Postgres database not found in Metabase")


def create_question():
    """Create a Metabase question (chart)"""
    session_id = metabase_login()
    headers = {"X-Metabase-Session": session_id}

    database_id = 2

    query = """
    SELECT sector, AVG("Last_Price") AS avg_price, AVG("PE_Ratio") AS avg_pe
    FROM stock_info
    GROUP BY sector
    ORDER BY avg_pe DESC;
    """

    payload = {
        "name": "Average PE by Sector",
        "dataset_query": {
            "type": "native",
            "native": {"query": query},
            "database": database_id
        },
        "display": "bar",
        "visualization_settings": {}
    }

    res = requests.post(f"{METABASE_URL}/api/card", headers=headers, json=payload)
    res.raise_for_status()
    card_id = res.json()["id"]
    print(f"✅ Question created with ID: {card_id}")
    return card_id


def create_dashboard():
    """Create a new dashboard"""
    session_id = metabase_login()
    headers = {"X-Metabase-Session": session_id}

    payload = {"name": "📊 Automated Stock Dashboard", "description": "Created via Airflow DAG"}
    res = requests.post(f"{METABASE_URL}/api/dashboard", headers=headers, json=payload)
    res.raise_for_status()
    dashboard_id = res.json()["id"]
    print(f"✅ Dashboard created with ID: {dashboard_id}")
    return dashboard_id


def add_card_to_dashboard(**context):
    """Add the created question to the dashboard"""
    session_id = metabase_login()
    headers = {"X-Metabase-Session": session_id}

    card_id = context["ti"].xcom_pull(task_ids="create_question")
    dashboard_id = context["ti"].xcom_pull(task_ids="create_dashboard")

    payload = {"cardId": card_id, "sizeX": 6, "sizeY": 4, "col": 0, "row": 0}
    res = requests.post(f"{METABASE_URL}/api/dashboard/{dashboard_id}/cards", headers=headers, json=payload)
    res.raise_for_status()
    print(f"✅ Card added to Dashboard {dashboard_id}")


def export_dashboard_png(**context):
    """Export the dashboard as a PNG file"""
    session_id = metabase_login()
    headers = {"X-Metabase-Session": session_id}

    dashboard_id = context["ti"].xcom_pull(task_ids="create_dashboard")
    # Use a default card ID 1 for screenshot (Metabase API has limitations; adjust as needed)
    response = requests.get(f"{METABASE_URL}/api/dashboard/{dashboard_id}/dashcard/1/query/png", headers=headers)
    
    with open("/opt/airflow/dags/dashboard.png", "wb") as f:
        f.write(response.content)
    print(f"✅ Dashboard image saved to {"/opt/airflow/dags/dashboard.png"}")


def send_email():
    """Send the dashboard image via email"""
    msg = EmailMessage()
    msg["Subject"] = "Automated Stock Dashboard Report"
    msg["From"] = SMTP_USER
    msg["To"] = ", ".join(RECIPIENTS)
    msg.set_content("Attached is the latest stock dashboard visualization.")

    with open("/opt/airflow/dags/dashboard.png", "rb") as f:
        msg.add_attachment(f.read(), maintype="image", subtype="png", filename="dashboard.png")

    with smtplib.SMTP(SMTP_SERVER, SMTP_PORT) as server:
        server.starttls()
        server.login(SMTP_USER, SMTP_PASS)
        server.send_message(msg)
    print("✅ Email sent successfully")


# ======================
# DAG DEFINITION
# ======================
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email": RECIPIENTS,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1
    
}

with DAG(
    dag_id="auto_metabase_dashboard",
    start_date=days_ago(1),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["metabase", "automation", "email"]
) as dag:

    t1 = PythonOperator(task_id="create_question", python_callable=create_question)
    t2 = PythonOperator(task_id="create_dashboard", python_callable=create_dashboard)
    t3 = PythonOperator(task_id="add_card", python_callable=add_card_to_dashboard, provide_context=True)
    t4 = PythonOperator(task_id="export_png", python_callable=export_dashboard_png, provide_context=True)
    t5 = PythonOperator(task_id="email_report", python_callable=send_email)

    t1 >> t2 >> t3 >> t4 >> t5