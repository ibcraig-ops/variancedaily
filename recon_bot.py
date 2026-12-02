import imaplib, email, gzip, pandas as pd, smtplib, io, os, json, re, requests
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from datetime import datetime

# --- CONFIGURATION ---
TRACKER_URL = "http://yourdailyvariances.free.nf/tracker.php"

def normalize_meter(val):
    s = str(val).strip()
    if 'e+' in s.lower():
        try:
            s = f"{float(s):.0f}"
        except ValueError:
            pass
    if '.' in s:
        parts = s.split('.')
        if parts[1] and int(parts[1]) > 0 and len(parts[0]) < 12:
            s = parts[0] + parts[1]
        else:
            s = parts[0]
    if len(s) in (10, 12) or (len(s) == 11 and s.startswith('12')):
        if not s.startswith('0'):
            s = '0' + s
    return s

def normalize_utility(val):
    u = re.sub(r'\s+', '', str(val or 'UNKNOWN').strip()).upper()
    if u in ('UNKNOWN', ''):
        return 'GARANTIA'
    if u == 'BILLINGONLINE':
        return 'PREPAYONLINE'
    return u

def send_email_report(tran_date, ipai_total, sandulela_total, variance, variances):
    print("Sending Email Notification...")
    msg = MIMEMultipart()
    msg['From'] = os.getenv('EMAIL_USER')
    msg['To'] = os.getenv('EMAIL_USER')
    msg['Subject'] = f"Recon Alert: {tran_date} (Var: R{variance:.2f})"

    var_list_html = "".join([f"<li>Meter {v['m']} ({v.get('u', 'UNKNOWN')}): R{v['diff']:.2f}</li>" for v in variances[:10]])
    if len(variances) > 10:
        var_list_html += "<li>... and more in the dashboard</li>"

    body = f"""
    <div style="font-family: Arial, sans-serif; color: #333;">
        <h2 style="color: #3182ce;">Recon Summary for {tran_date}</h2>
        <p><b>IPAI (Bank) Total:</b> R{ipai_total:.2f}</p>
        <p><b>Sandulela iPay.Recon Total:</b> R{sandulela_total:.2f}</p>
        <p><b>Final Variance:</b> <span style="color:{'red' if abs(variance) > 0.1 else 'green'}">R{variance:.2f}</span></p>
        <hr>
        <h3>Top Variances:</h3>
        <ul>{var_list_html if variances else "<li>No variances found.</li>"}</ul>
        <p><i>Check your <a href="http://yourdailyvariances.free.nf">Dashboard</a> for the full audit trail.</i></p>
    </div>
    """
    msg.attach(MIMEText(body, 'html'))

    try:
        server = smtplib.SMTP("smtp.gmail.com", 587)
        server.starttls()
        server.login(os.getenv('EMAIL_USER'), os.getenv('EMAIL_PASS'))
        server.send_message(msg)
        server.quit()
        print("✓ Email sent successfully.")
    except Exception as e:
        print(f"Email failed to send: {e}")

def get_attachments():
    print("Connecting to Gmail...")
    try:
        mail = imaplib.IMAP4_SSL("imap.gmail.com", timeout=30)
        mail.login(os.getenv('EMAIL_USER'), os.getenv('EMAIL_PASS'))
        mail.select("inbox")
        
        status, messages = mail.search(None, 'ALL')
        ipai_bytes, sandulela_bytes = None, None
        message_ids = messages[0].split()
        
        print("Scanning the last 50 emails for the latest IPAI (.gz) and Sandulela iPay.Recon (.csv) files...")
        for num in reversed(message_ids[-50:]):
            res, msg_data = mail.fetch(num, "(RFC822)")
            for response_part in msg_data:
                if isinstance(response_part, tuple):
                    msg = email.message_from_bytes(response_part[1])
                    for part in msg.walk():
                        if part.get_content_maintype() == 'multipart' or part.get('Content-Disposition') is None:
                            continue
                        filename = part.get_filename()
                        if not filename:
                            continue
                        fn = filename.lower().strip()
                        
                        # 1. Lock in the latest IPAI Utility file (.gz)
                        if fn.endswith('.gz') and 'ipai' in fn and 'markup_per_utility' in fn and not ipai_bytes:
                            print(f"✓ Found Latest IPAI Utility File: {filename}")
                            ipai_bytes = gzip.decompress(part.get_payload(decode=True))
                            
                        # 2. Lock in the latest Sandulela iPay.Recon file (.csv)
                        elif fn.startswith('ipay.recon.') and fn.endswith('.csv') and not sandulela_bytes:
                            print(f"✓ Found Latest Sandulela iPay.Recon File: {filename}")
                            sandulela_bytes = part.get_payload(decode=True)
            
            if ipai_bytes and sandulela_bytes:
                break
                
        return ipai_bytes, sandulela_bytes
    except Exception as e:
        print(f"Gmail Access Error: {e}")
        return None, None

def run_recon():
    ipai_raw, sandulela_raw = get_attachments()
    if not ipai_raw or not sandulela_raw:
        print("Required files missing (need both IPAI .gz and Sandulela IPay.Recon .csv). Process stopped.")
        return

    # 1. PROCESS IPAI BANK FILE
    df_ipai = pd.read_csv(io.BytesIO(ipai_raw), header=None, names=range(50), on_bad_lines='skip', engine='python')
    df_ipai = df_ipai[df_ipai[0] == 'IPAI'].copy()
    raw_date = str(df_ipai.iloc[0, 8]).split('.')[0]
    tran_date = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:8]}"
    
    df_ipai['meter_norm'] = df_ipai[14].apply(normalize_meter)
    df_ipai['util_norm'] = df_ipai[19].apply(normalize_utility)
    df_ipai['amt'] = pd.to_numeric(df_ipai[13], errors='coerce') / 100.0
    df_ipai = df_ipai.dropna(subset=['amt'])
    
    utility_totals = df_ipai.groupby('util_norm')['amt'].sum().to_dict()
    meter_to_utility = df_ipai.set_index('meter_norm')['util_norm'].to_dict()
    
    ipai_tx = {}
    for _, row in df_ipai.iterrows():
        m = row['meter_norm']
        ipai_tx.setdefault(m, []).append(float(row['amt']))

    # 2. PROCESS SANDULELA iPay.Recon CSV
    df_sand = pd.read_csv(io.BytesIO(sandulela_raw), sep=';', dtype=str)
    df_sand.columns = [str(c).strip() for c in df_sand.columns]
    
    # Exclude footer summary line ("Total Transactions: ...") and keep Successful rows
    df_sand = df_sand[df_sand['Meter Number'].notna()].copy()
    df_sand = df_sand[~df_sand['Provider'].astype(str).str.lower().str.startswith('total')].copy()
    if 'Status' in df_sand.columns:
        df_sand = df_sand[df_sand['Status'].astype(str).str.strip().str.lower().isin(['successful', '3'])].copy()
    
    df_sand['meter_norm'] = df_sand['Meter Number'].apply(normalize_meter)
    df_sand['util_norm'] = df_sand['Utility'].apply(normalize_utility)
    df_sand['amt'] = pd.to_numeric(df_sand['Amount'], errors='coerce')
    df_sand = df_sand.dropna(subset=['amt'])
    
    sand_tx = {}
    for _, row in df_sand.iterrows():
        m = row['meter_norm']
        sand_tx.setdefault(m, []).append(float(row['amt']))
        if m not in meter_to_utility:
            meter_to_utility[m] = row['util_norm']

    # 3. INSTANCE-BASED PAIR COMPILATION
    all_meters = set(ipai_tx.keys()) | set(sand_tx.keys())
    variances = []
    t1 = sum(sum(l) for l in ipai_tx.values())
    t2 = sum(sum(l) for l in sand_tx.values())
    
    for m in all_meters:
        arr1 = ipai_tx.get(m, [])
        arr2 = sand_tx.get(m, [])
        sum1 = sum(arr1)
        sum2 = sum(arr2)
        
        if abs(sum1 - sum2) > 0.01:
            u_name = meter_to_utility.get(m, "UNKNOWN")
            max_len = max(len(arr1), len(arr2))
            for i in range(max_len):
                v1 = arr1[i] if i < len(arr1) else 0.0
                v2 = arr2[i] if i < len(arr2) else 0.0
                variances.append({'m': str(m), 'v1': v1, 'v2': v2, 'diff': v1 - v2, 'u': u_name})
            try:
                requests.post(TRACKER_URL, json={"meter_number": str(m), "amount": sum1 - sum2, "tranDate": tran_date, "isRobotSync": True}, timeout=3)
            except Exception:
                pass

    # 4. SAVE HISTORIC SUMMARY (DEDUPLICATING ROBOT RUNS FOR SAME DATE)
    new_run = {
        "run_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "tran_date": tran_date,
        "ipai_total": t1,
        "pes_total": t2,
        "variance": t1 - t2,
        "utility_totals": utility_totals,
        "items": variances,
        "source": "ROBOT"
    }
    
    h_file = 'history_data.json'
    all_h = []
    if os.path.exists(h_file):
        try:
            with open(h_file, 'r') as f:
                all_h = json.load(f)
        except Exception:
            all_h = []
    
    all_h = [r for r in all_h if not (r.get("tran_date") == tran_date and str(r.get("source", "")).upper() == "ROBOT")]
    all_h.insert(0, new_run)
    with open(h_file, 'w') as f:
        json.dump(all_h[:91], f, indent=4)
        
    send_email_report(tran_date, t1, t2, t1 - t2, variances)
    print(f"Recon Successful. Record saved for {tran_date} (IPAI: R{t1:.2f}, Sandulela: R{t2:.2f}, Var: R{t1 - t2:.2f})")

if __name__ == "__main__":
    run_recon()
